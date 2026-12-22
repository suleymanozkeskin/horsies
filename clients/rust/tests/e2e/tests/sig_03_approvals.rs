//! Scenario SIG-03: signal-wait nodes take buffered signals by match key and time out.

use std::sync::Arc;
use std::time::{Duration, Instant};

use horsies::{
    CommandOutcome, RunEndKind, RunningSteps, SignalDelivery, SignalOutcome, SignalReason,
    StartOutcome, StepFacts, StepStateCode, WaitError, WorkflowRef, WorkflowRunEvent,
};
use horsies_core::text_forms::WorkflowRunIdText;
use horsies_e2e::harness::{
    Scenario, live_worker_id, producer, wait_for_workers, wait_until, when_range_open,
};
use horsies_e2e::helpers::{wait_body_keys, wait_for_end};
use horsies_e2e::invariants::{self, body_key, completed_text, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mix;
use horsies_e2e::programs::approvals::{
    self as program, COOL_OFF, Expense, FINANCE_APPROVAL, FinanceApproval, MANAGER_APPROVAL,
    ManagerApproval, Payment,
};
use horsies_e2e::programs::approvals::{RACE_SIGNAL, RaceDone, RaceIn, RaceSignal};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const FIRST_EXPENSE: &str = "E1";
const SECOND_EXPENSE: &str = "E2";
const EB: &str = "EB";

async fn node_facts<W: WorkflowRef>(app: &horsies::Client, run: &W, node: &str) -> StepFacts {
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
        Ok(actual) => {
            // guarantee: E06p
            assert_eq!(actual, expected, "expense_approval end")
        }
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

const RACE_RUNS: usize = 16;
const RACE_TIMEOUT_MS: u64 = 400;
const RACE_OFFSETS: [f64; 7] = [-0.060, -0.020, -0.005, 0.0, 0.005, 0.020, 0.060];
const EQUAL_TIMEOUT_MS: u64 = 1500;
const EQUAL_LABEL: &str = "equal-time";

fn run_uuid(run: &program::RaceRef) -> uuid::Uuid {
    let text = run.id().to_string();
    WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("the run id text {text:?}: {cause}"))
        .0
}

async fn signal_wait_due(
    url: &str,
    runs: &[program::RaceRef],
) -> std::collections::BTreeMap<uuid::Uuid, chrono::DateTime<chrono::Utc>> {
    let ids: Vec<uuid::Uuid> = runs.iter().map(run_uuid).collect();
    let client = ledger::connect(url)
        .await
        .expect("connect for signal_wait due");
    let rows = client
        .query(
            "SELECT workflow_run_id, due_at FROM horsies.horsies_workflow_run_steps \
             WHERE workflow_run_id = ANY($1::uuid[]) AND kind = 6",
            &[&ids],
        )
        .await
        .expect("the signal-wait due rows");
    rows.iter()
        .map(|row| {
            (
                row.get::<_, uuid::Uuid>(0),
                row.get::<_, chrono::DateTime<chrono::Utc>>(1),
            )
        })
        .collect()
}

async fn wait_step_error(url: &str, run: &program::RaceRef, step: u32) -> (i32, String) {
    let run_uuid = run_uuid(run);
    let client = ledger::connect(url)
        .await
        .expect("connect for the wait step outcome");
    let rows = client
        .query(
            "SELECT o.outcome_kind::int, ec.code \
             FROM horsies.horsies_workflow_run_step_outcomes o \
             JOIN horsies.horsies_error_codes ec ON ec.error_code_id = o.error_code_id \
             WHERE o.workflow_run_id = $1 AND o.step_seq = $2::int",
            &[
                &run_uuid,
                &i32::try_from(step).expect("the step number fits i32"),
            ],
        )
        .await
        .expect("the wait step outcome rows");
    assert_eq!(rows.len(), 1, "{rows:?}");
    (rows[0].get(0), rows[0].get(1))
}

fn offset_duration(offset: f64) -> (bool, Duration) {
    if offset >= 0.0 {
        (true, Duration::from_secs_f64(offset))
    } else {
        (false, Duration::from_secs_f64(-offset))
    }
}

async fn race_scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig03_race")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Approvals, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = Arc::new(producer(program::definitions(mode), &url).expect("the app"));
    let _worker = live_worker_id(&app, worker_pid).await;

    let mut runs: Vec<program::RaceRef> = Vec::new();
    let mut labels: Vec<String> = Vec::new();
    let mut offsets: Vec<f64> = Vec::new();
    for index in 0..RACE_RUNS {
        let label = format!("race-{index}");
        let offset = RACE_OFFSETS[index % RACE_OFFSETS.len()];
        let started = when_range_open(async || {
            app.start(program::race_call(
                mode,
                RaceIn {
                    label: label.clone(),
                    timeout_ms: RACE_TIMEOUT_MS,
                },
            ))
            .await
        })
        .await;
        let run = match started {
            StartOutcome::Started(started) => started.run,
            other => panic!("start race run {label}: {other:?}"),
        };
        runs.push(run);
        labels.push(label);
        offsets.push(offset);
    }

    let due_by_run = wait_until(
        async || {
            let due = signal_wait_due(&url, &runs).await;
            (due.len() == runs.len()).then_some(due)
        },
        STEP_BOUND,
        "the signal-wait nodes of the race runs open",
    )
    .await;
    let now_db = app.ops().database_time().await.expect("database time");
    let now_mono = Instant::now();

    let mut handles = Vec::new();
    for (run, label, offset) in runs
        .iter()
        .cloned()
        .zip(labels.iter().cloned())
        .zip(offsets.iter().copied())
        .map(|((run, label), offset)| (run, label, offset))
    {
        let due = *due_by_run
            .get(&run_uuid(&run))
            .expect("the due time of the race run");
        let until_due = (due - now_db).to_std().unwrap_or(Duration::ZERO);
        let (add, length) = offset_duration(offset);
        let base = now_mono + until_due;
        let target = if add {
            base + length
        } else {
            base.checked_sub(length).unwrap_or(base)
        };
        let app_clone = Arc::clone(&app);
        handles.push(tokio::spawn(async move {
            let now = Instant::now();
            if target > now {
                tokio::time::sleep(target - now).await;
            }
            app_clone
                .signal(
                    &run,
                    RACE_SIGNAL
                        .with(RaceSignal {
                            label: label.clone(),
                        })
                        .match_key(label.as_str()),
                )
                .await
        }));
    }
    let mut answers = Vec::new();
    for handle in handles {
        answers.push(handle.await.expect("the signal task ends"));
    }

    for ((run, label), answer) in runs.iter().zip(labels.iter()).zip(answers) {
        let end = wait_for_end(&app, run, STEP_BOUND).await;
        assert_eq!(
            end,
            Ok(RaceDone {
                label: label.clone()
            }),
            "{label}"
        );
        let facts = node_facts(&app, run, "wait").await;
        let facts = match facts {
            StepFacts::Ended(ended) => ended,
            other => panic!("{label}: wait facts: {other:?}"),
        };
        let events = invariants::history(&app, run).await;
        let consumed: Vec<_> = events
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::SignalConsumed { step, .. } => Some(*step),
                _ => None,
            })
            .collect();
        let accepted: Vec<_> = events
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::SignalAccepted { delivery, .. } => Some(*delivery),
                _ => None,
            })
            .collect();
        let wait_states: Vec<StepStateCode> = events
            .iter()
            .filter_map(|row| match row.event {
                WorkflowRunEvent::StepRecorded { step, state, .. }
                    if step == facts.number
                        && (state == StepStateCode::Succeeded
                            || state == StepStateCode::Failed) =>
                {
                    Some(state)
                }
                _ => None,
            })
            .collect();
        // guarantee: G04p
        assert_eq!(wait_states.len(), 1, "{label}: {wait_states:?}");
        if facts.end == RunEndKind::Completed {
            // guarantee: G04p
            assert_eq!(consumed.len(), 1, "{label}: {events:?}");
            assert_eq!(consumed[0], facts.number, "{label}");
            assert!(
                matches!(answer, SignalOutcome::Signaled(_)),
                "{label}: {answer:?}"
            );
            assert_eq!(accepted.len(), 1, "{label}: {accepted:?}");
            invariants::check_signals_once(
                &app,
                run,
                &[(accepted[0], invariants::SignalResolution::Consumed)],
            )
            .await;
        } else {
            assert_eq!(facts.end, RunEndKind::Failed, "{label}");
            // guarantee: G04p
            assert_eq!(consumed, Vec::<u32>::new(), "{label}: {events:?}");
            let (kind, code) = wait_step_error(&url, run, facts.number).await;
            assert_eq!(kind, 2, "{label}: the wait step outcome kind");
            // guarantee: G04p
            assert_eq!(code, "SIGNAL_WAIT_TIMED_OUT", "{label}");
            match answer {
                SignalOutcome::Signaled(_) => {
                    assert_eq!(accepted.len(), 1, "{label}: {accepted:?}");
                    assert_eq!(
                        accepted[0],
                        SignalDelivery::Buffered,
                        "{label}: {accepted:?}"
                    );
                    invariants::check_signals_once(
                        &app,
                        run,
                        &[(
                            SignalDelivery::Buffered,
                            invariants::SignalResolution::NotConsumedAtEnd,
                        )],
                    )
                    .await;
                }
                other => {
                    assert!(
                        matches!(other, SignalOutcome::NotSignaled(_)),
                        "{label}: {other:?}"
                    );
                    assert_eq!(
                        accepted,
                        Vec::<SignalDelivery>::new(),
                        "{label}: {accepted:?}"
                    );
                }
            }
        }
    }

    let equal_started = when_range_open(async || {
        app.start(program::race_call(
            mode,
            RaceIn {
                label: EQUAL_LABEL.to_owned(),
                timeout_ms: EQUAL_TIMEOUT_MS,
            },
        ))
        .await
    })
    .await;
    let equal = match equal_started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start equal-time run: {other:?}"),
    };
    let equal_due = wait_until(
        async || {
            signal_wait_due(&url, std::slice::from_ref(&equal))
                .await
                .get(&run_uuid(&equal))
                .copied()
        },
        STEP_BOUND,
        "the equal-time signal-wait node open",
    )
    .await;
    let _exit = scenario
        .workers
        .get(worker)
        .kill_tree()
        .expect("the first worker is killed");
    wait_until(
        async || {
            let now = app.ops().database_time().await.expect("database time");
            (now >= equal_due + chrono::Duration::milliseconds(50)).then_some(())
        },
        Duration::from_millis(EQUAL_TIMEOUT_MS) + STEP_BOUND,
        "the signal-wait deadline passed with no live worker",
    )
    .await;
    let first = app
        .signal(
            &equal,
            RACE_SIGNAL
                .with(RaceSignal {
                    label: EQUAL_LABEL.to_owned(),
                })
                .match_key(EQUAL_LABEL),
        )
        .await;
    let first = match first {
        SignalOutcome::Signaled(signaled) => signaled,
        other => panic!("first equal-time signal: {other:?}"),
    };
    assert_eq!(first.delivery, SignalDelivery::Buffered, "{first:?}");
    let second = app
        .signal(
            &equal,
            RACE_SIGNAL
                .with(RaceSignal {
                    label: EQUAL_LABEL.to_owned(),
                })
                .match_key(EQUAL_LABEL),
        )
        .await;
    assert!(
        matches!(
            &second,
            SignalOutcome::NotSignaled(SignalReason::SignalBufferFull(_))
        ),
        "{second:?}"
    );
    let worker2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let worker2_pid = scenario.workers.pid(worker2);
    let _worker2 = live_worker_id(&app, worker2_pid).await;
    let end = wait_for_end(&app, &equal, STEP_BOUND).await;
    assert_eq!(
        end,
        Ok(RaceDone {
            label: EQUAL_LABEL.to_owned()
        }),
        "equal-time end"
    );
    let facts = node_facts(&app, &equal, "wait").await;
    match facts {
        StepFacts::Ended(ended) => assert_eq!(ended.end, RunEndKind::Failed),
        other => panic!("equal-time wait facts: {other:?}"),
    }
    let equal_step = match node_facts(&app, &equal, "wait").await {
        StepFacts::Ended(ended) => ended.number,
        other => panic!("equal-time wait facts: {other:?}"),
    };
    let (kind, code) = wait_step_error(&url, &equal, equal_step).await;
    assert_eq!(kind, 2, "equal-time wait step outcome kind");
    assert_eq!(code, "SIGNAL_WAIT_TIMED_OUT");
    invariants::check_signals_once(
        &app,
        &equal,
        &[(
            SignalDelivery::Buffered,
            invariants::SignalResolution::NotConsumedAtEnd,
        )],
    )
    .await;
    let mut labels_with_equal: Vec<&str> = labels.iter().map(String::as_str).collect();
    labels_with_equal.push(EQUAL_LABEL);
    invariants::check_effects_once(&url, &effect_set(&[("race_observe", &labels_with_equal)]))
        .await;
    invariants::check_no_stuck_run(&app).await;
    let client = Arc::try_unwrap(app).unwrap_or_else(|_| panic!("the app is the last owner"));
    client.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    race_scenario,
    [
        Isolated => sig_03_a_signal_racing_a_signal_wait_timeout_gives_exactly_one_outcome_isolated,
        SharedAsync => sig_03_a_signal_racing_a_signal_wait_timeout_gives_exactly_one_outcome_shared_async,
    ]
);
