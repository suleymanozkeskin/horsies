//! Scenario SIG-02: usage metering. `signal_or_start` keeps one run per customer on both forms, also under concurrent
//! callers, and refuses a key whose run ended inside its keep window.

use std::collections::BTreeSet;
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, Once, Origin, PageRequest, RunEndKind, RunEnded, RunFilter,
    RunSummary, SignalOrStartOutcome, SignalOutcome, StepFacts, StepKind, TaskRunId, TaskRunState,
    WaitAnswer, WorkflowRef, WorkflowRunEvent,
    sets::{SignalOrStartReason, SignalReason},
};
use perennial_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{
    self, EffectSet, PAGE_SIZE, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::metering::{
    self as program, Billed, Close, KEEP, MeterIn, MeterRunRef, Metered, SessionGraphRunRef, USAGE,
    Usage,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CONCURRENT_CALLERS: usize = 8;

fn key_of(customer: &str) -> Once {
    Once::keep(format!("cust-{customer}"), KEEP)
}

async fn consumed_count<W: WorkflowRef>(app: &Client, run: &W) -> usize {
    invariants::history(app, run)
        .await
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .count()
}

async fn wait_consumed<W: WorkflowRef>(app: &Client, run: &W, count: usize, what: &str) {
    let read = async || (consumed_count(app, run).await >= count).then_some(());
    wait_until(read, STEP_BOUND, what).await;
}

async fn check_signal_events<W: WorkflowRef>(
    app: &Client,
    run: &W,
    accepted: usize,
    consumed: usize,
    left: usize,
    subject: &str,
) {
    let rows = invariants::history(app, run).await;
    let started = rows
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::Started { .. }))
        .count();
    // guarantee: R05p
    assert_eq!(started, 1, "{subject}: more than one run start");
    let accepted_count = rows
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .count();
    // guarantee: R14p
    assert_eq!(accepted_count, accepted, "{subject}: accepted");
    let mut consumed_steps: Vec<u32> = rows
        .iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::SignalConsumed { step, .. } => Some(step),
            _ => None,
        })
        .collect();
    // guarantee: R03p
    assert_eq!(
        consumed_steps.len(),
        consumed,
        "{subject}: {} consumed, expected {consumed}",
        consumed_steps.len()
    );
    consumed_steps.sort_unstable();
    consumed_steps.dedup();
    // guarantee: S6
    assert_eq!(
        consumed_steps.len(),
        consumed,
        "{subject}: one step consumed two signals"
    );
    let unconsumed = rows
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
        .count();
    assert_eq!(unconsumed, left, "{subject}: left unconsumed");
}

async fn check_task_end(
    app: &Client,
    fresh: &Client,
    task_ref: &program::BillTaskRef,
    expected_customer: &str,
    subject: &str,
) {
    let expected = Billed {
        customer: expected_customer.to_owned(),
    };
    match app.wait(task_ref, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(actual)) => {
            assert_eq!(actual, expected, "{subject}: wait outcome")
        }
        other => panic!("{subject}: {other:?}"),
    }
    match app.state(task_ref).await {
        Ok(state) => assert!(
            matches!(
                state.state,
                TaskRunState::Ended(RunEnded {
                    end: RunEndKind::Completed,
                    ..
                })
            ),
            "{subject}: {state:?}"
        ),
        Err(reason) => panic!("{subject}: {reason}"),
    }
    let attempts = invariants::attempts(app, task_ref).await;
    assert_eq!(attempts.len(), 1, "{subject}: {attempts:?}");
    match &attempts[0] {
        AttemptFacts::Ended(ended) => assert!(
            matches!(ended.end, AttemptEnd::Completed { .. }),
            "{subject}: {ended:?}"
        ),
        other => panic!("{subject}: {other}"),
    }
    assert_eq!(
        invariants::read_text(fresh, task_ref).await,
        completed_text(&expected),
        "{subject}: a fresh app read another outcome"
    );
}

async fn check_record_task_end(app: &Client, fresh: &Client, task_ref: &program::RecordTaskRef) {
    let expected = Billed {
        customer: "units-3".to_owned(),
    };
    match app.wait(task_ref, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(actual)) => assert_eq!(actual, expected, "record: wait outcome"),
        other => panic!("record: {other:?}"),
    }
    match app.state(task_ref).await {
        Ok(state) => assert!(
            matches!(
                state.state,
                TaskRunState::Ended(RunEnded {
                    end: RunEndKind::Completed,
                    ..
                })
            ),
            "record: {state:?}"
        ),
        Err(reason) => panic!("record: {reason}"),
    }
    let attempts = invariants::attempts(app, task_ref).await;
    assert_eq!(attempts.len(), 1, "record: {attempts:?}");
    match &attempts[0] {
        AttemptFacts::Ended(ended) => assert!(
            matches!(ended.end, AttemptEnd::Completed { .. }),
            "record: {ended:?}"
        ),
        other => panic!("record: {other}"),
    }
    assert_eq!(
        invariants::read_text(fresh, task_ref).await,
        completed_text(&expected),
        "record: a fresh app read another outcome"
    );
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Metering, mode);
    let _worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    wait_for_workers(&app, 1).await;

    // 1. A customer: the first signal starts the run, the second signals it.
    let first = when_range_open(async || {
        app.signal_or_start(
            program::meter_call(
                mode,
                MeterIn {
                    customer: "c1".to_owned(),
                },
            ),
            key_of("c1"),
            USAGE.with(Usage { units: 5 }).dedup_key("c1-usage-1"),
        )
        .await
    })
    .await;
    let c1: MeterRunRef = match first {
        SignalOrStartOutcome::StartedWithSignal(started) => started.run,
        other => panic!("first c1 signal: {other:?}"),
    };
    let second = app
        .signal_or_start(
            program::meter_call(
                mode,
                MeterIn {
                    customer: "c1".to_owned(),
                },
            ),
            key_of("c1"),
            USAGE.with(Usage { units: 7 }).dedup_key("c1-usage-2"),
        )
        .await;
    match second {
        SignalOrStartOutcome::SignaledOpenRun(signaled) => {
            assert_eq!(signaled.run.id(), c1.id(), "second c1 signal")
        }
        other => panic!("second c1 signal: {other:?}"),
    }

    // 2. Eight concurrent callers, eight dedup keys: one run, eight accepted signals.
    macro_rules! c2_call {
        ($n:expr) => {
            app.signal_or_start(
                program::meter_call(
                    mode,
                    MeterIn {
                        customer: "c2".to_owned(),
                    },
                ),
                key_of("c2"),
                USAGE
                    .with(Usage { units: 1 })
                    .dedup_key(format!("caller-{}", $n)),
            )
        };
    }
    let (a0, a1, a2, a3, a4, a5, a6, a7) = tokio::join!(
        c2_call!(0),
        c2_call!(1),
        c2_call!(2),
        c2_call!(3),
        c2_call!(4),
        c2_call!(5),
        c2_call!(6),
        c2_call!(7)
    );
    let answers = [a0, a1, a2, a3, a4, a5, a6, a7];
    let mut started_count = 0usize;
    let mut signaled_count = 0usize;
    let mut c2_ids: BTreeSet<String> = BTreeSet::new();
    let mut c2_run: Option<MeterRunRef> = None;
    for answer in answers {
        match answer {
            SignalOrStartOutcome::StartedWithSignal(started) => {
                started_count += 1;
                let _inserted = c2_ids.insert(started.run.id().to_string());
                c2_run = Some(started.run);
            }
            SignalOrStartOutcome::SignaledOpenRun(signaled) => {
                signaled_count += 1;
                let _inserted = c2_ids.insert(signaled.run.id().to_string());
            }
            other => panic!("concurrent c2 caller: {other:?}"),
        }
    }
    assert_eq!(started_count, 1, "{c2_ids:?}");
    assert_eq!(signaled_count, CONCURRENT_CALLERS - 1, "{c2_ids:?}");
    assert_eq!(c2_ids.len(), 1, "{c2_ids:?}");
    let c2 = c2_run.expect("one c2 caller started the run");

    // 3. The graph: the first signal starts it, the second is buffered and never consumed.
    let g_first = when_range_open(async || {
        app.signal_or_start(
            program::session_graph_call(
                mode,
                MeterIn {
                    customer: "g1".to_owned(),
                },
            ),
            key_of("g1"),
            USAGE.with(Usage { units: 3 }).dedup_key("g1-usage-1"),
        )
        .await
    })
    .await;
    let g1: SessionGraphRunRef = match g_first {
        SignalOrStartOutcome::StartedWithSignal(started) => started.run,
        other => panic!("first g1 signal: {other:?}"),
    };
    let g_second = app
        .signal_or_start(
            program::session_graph_call(
                mode,
                MeterIn {
                    customer: "g1".to_owned(),
                },
            ),
            key_of("g1"),
            USAGE.with(Usage { units: 4 }).dedup_key("g1-usage-2"),
        )
        .await;
    match g_second {
        SignalOrStartOutcome::SignaledOpenRun(signaled) => {
            assert_eq!(signaled.run.id(), g1.id(), "second g1 signal")
        }
        other => panic!("second g1 signal: {other:?}"),
    }

    // 4. Close the two sessions after they took every usage; wait for the ends.
    wait_consumed(&app, &c1, 2, "c1 took both usages").await;
    wait_consumed(&app, &c2, CONCURRENT_CALLERS, "c2 took all usages").await;
    for run in [&c1, &c2] {
        match app
            .signal(
                run,
                program::CLOSE.with(Close {
                    reason: "month end".to_owned(),
                }),
            )
            .await
        {
            SignalOutcome::Signaled(_) => {}
            other => panic!("close signal: {other:?}"),
        }
    }
    let end_c1 = wait_for_end(&app, &c1, STEP_BOUND).await;
    let end_c2 = wait_for_end(&app, &c2, STEP_BOUND).await;
    let end_g1 = wait_for_end(&app, &g1, STEP_BOUND).await;
    let expected_c1 = Metered {
        customer: "c1".to_owned(),
        total: 12,
    };
    let expected_c2 = Metered {
        customer: "c2".to_owned(),
        total: CONCURRENT_CALLERS as i64,
    };
    let expected_g1 = Billed {
        customer: "units-3".to_owned(),
    };
    match end_c1 {
        Ok(actual) => assert_eq!(actual, expected_c1),
        other => panic!("c1 end: {other:?}"),
    }
    match end_c2 {
        Ok(actual) => assert_eq!(actual, expected_c2),
        other => panic!("c2 end: {other:?}"),
    }
    match end_g1 {
        Ok(actual) => assert_eq!(actual, expected_g1),
        other => panic!("g1 end: {other:?}"),
    }

    // 5. Inside the keep window the key of an ended run is refused; a plain signal to it is refused too.
    let refused = app
        .signal_or_start(
            program::meter_call(
                mode,
                MeterIn {
                    customer: "c1".to_owned(),
                },
            ),
            key_of("c1"),
            USAGE.with(Usage { units: 1 }).dedup_key("c1-usage-3"),
        )
        .await;
    match refused {
        SignalOrStartOutcome::NotSignaledOrStarted(reason) => assert!(
            matches!(reason, SignalOrStartReason::KeyRunEndedInsideWindow(_)),
            "refused reason: {reason:?}"
        ),
        other => panic!("refused signal_or_start: {other:?}"),
    }
    let late = app.signal(&c1, USAGE.with(Usage { units: 1 })).await;
    match late {
        SignalOutcome::NotSignaled(reason) => assert!(
            matches!(reason, SignalReason::RunAlreadyEnded(_)),
            "late signal reason: {reason:?}"
        ),
        other => panic!("late signal: {other:?}"),
    }

    // signals_once, outcome_everywhere, lineage.
    check_signal_events(&app, &c1, 3, 3, 0, "c1").await;
    check_signal_events(
        &app,
        &c2,
        CONCURRENT_CALLERS + 1,
        CONCURRENT_CALLERS + 1,
        0,
        "c2",
    )
    .await;
    check_signal_events(&app, &g1, 2, 1, 1, "g1").await;
    invariants::check_workflow_end(
        &app,
        &c1,
        RunEndKind::Completed,
        &completed_text(&expected_c1),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &c2,
        RunEndKind::Completed,
        &completed_text(&expected_c2),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &g1,
        RunEndKind::Completed,
        &completed_text(&expected_g1),
    )
    .await;
    invariants::check_origin(&app, &c1, &Origin::SentByCaller).await;
    invariants::check_origin(&app, &c2, &Origin::SentByCaller).await;
    invariants::check_origin(&app, &g1, &Origin::SentByCaller).await;

    let sessions = match app
        .ops()
        .list_runs(
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .name("sig02_meter_session"),
            PageRequest::first(PAGE_SIZE),
        )
        .await
    {
        Ok(page) => page,
        Err(reason) => panic!("list meter_session runs: {reason}"),
    };
    let session_ids: BTreeSet<String> = sessions
        .items
        .iter()
        .map(|item| match item {
            RunSummary::Workflow(row) => row.run_id.to_string(),
            other => panic!("meter_session list row: {other:?}"),
        })
        .collect();
    let expected_sessions: BTreeSet<String> = [c1.id().to_string(), c2.id().to_string()].into();
    assert_eq!(session_ids, expected_sessions);
    let graphs = match app
        .ops()
        .list_runs(
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .name("sig02_session_graph"),
            PageRequest::first(PAGE_SIZE),
        )
        .await
    {
        Ok(page) => page,
        Err(reason) => panic!("list session_graph runs: {reason}"),
    };
    let graph_ids: BTreeSet<String> = graphs
        .items
        .iter()
        .map(|item| match item {
            RunSummary::Workflow(row) => row.run_id.to_string(),
            other => panic!("session_graph list row: {other:?}"),
        })
        .collect();
    let expected_graphs: BTreeSet<String> = [g1.id().to_string()].into();
    assert_eq!(graph_ids, expected_graphs);

    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    for (run, expected_text, subject) in [
        (&c1, completed_text(&expected_c1), "c1"),
        (&c2, completed_text(&expected_c2), "c2"),
    ] {
        assert_eq!(
            invariants::read_text(&fresh, run).await,
            expected_text,
            "{subject}: a fresh app read another outcome"
        );
    }
    assert_eq!(
        invariants::read_text(&fresh, &g1).await,
        completed_text(&expected_g1),
        "g1: a fresh app read another outcome"
    );

    // Task-run end surfaces of the bill steps and the graph record node.
    for (label, run) in [("c1", &c1), ("c2", &c2)] {
        let steps = invariants::steps(&app, run).await;
        let task_steps: Vec<&StepFacts> = steps
            .iter()
            .filter(|step| matches!(step, StepFacts::Ended(ended) if ended.kind == StepKind::Task))
            .collect();
        assert_eq!(task_steps.len(), 1, "{label}: {task_steps:?}");
        let number = task_steps[0].number();
        let made = invariants::step_run_id(&app, run, StepAddress::Number(number))
            .await
            .unwrap_or_else(|| panic!("{label}: bill step made no run"));
        let id: TaskRunId = task_id(made, &format!("{label} bill step"));
        let task_ref = program::bill_ref(id);
        check_task_end(&app, &fresh, &task_ref, label, &format!("{label} bill")).await;
    }
    let record_id = invariants::step_run_id(&app, &g1, StepAddress::Node("record"))
        .await
        .expect("record node made a run");
    let record_id = task_id(record_id, "record node");
    let record_ref = program::record_ref(record_id);
    check_record_task_end(&app, &fresh, &record_ref).await;
    fresh.close().await;

    // effects_once, bodies_bounded, no_stuck_run.
    let expected_effects: EffectSet = effect_set(&[("bill", &["c1", "c2"]), ("record", &["g1"])]);
    invariants::check_effects_once(&url, &expected_effects).await;
    let mut expected_starts = std::collections::BTreeMap::new();
    let _previous = expected_starts.insert(body_key("bill", "c1"), 1);
    let _previous = expected_starts.insert(body_key("bill", "c2"), 1);
    let _previous = expected_starts.insert(body_key("record", "g1"), 1);
    invariants::check_body_starts(&url, &expected_starts).await;
    assert!(
        ledger::repeats(&url).await.expect("the repeats").is_empty(),
        "the ledger holds effect repeats"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => sig_02_signal_or_start_keeps_one_run_per_customer_on_both_forms_shared_async,
        Isolated => sig_02_signal_or_start_keeps_one_run_per_customer_on_both_forms_isolated,
    ]
);
