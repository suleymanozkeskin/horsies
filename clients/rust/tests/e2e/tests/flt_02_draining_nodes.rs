//! Scenario FLT-02: a cancelled graph whose running node is still draining loses its worker.

use std::collections::BTreeMap;

use horsies::{
    Client, CommandOutcome, NoError, Reason, ReasonCode, RunEndKind, StepFacts, TaskRunId,
    WaitError, WorkflowRunOpenCode, WorkflowRunStatus,
};
use horsies_e2e::flt_helpers::{
    RECOVERED_WORK_BOUND, check_fresh_read, check_lost_once, is_lost_with_worker, start_run,
    wait_body_starts,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use horsies_e2e::invariants::{self, StepAddress, Waited, body_key, effect_set, task_id};
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::draining_nodes::{
    self as program, DEFAULT_LABEL, Done, DrainRef, Label, RETRIED_LABEL,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn is_cancelled_by_operator(
    end: &Result<Done, WaitError<NoError, horsies::GraphRunEndReason>>,
) -> bool {
    match end {
        Err(WaitError::NotCompleted(not_completed)) => {
            Reason::code(&not_completed.reason) == ReasonCode::CancelledByOperator
        }
        Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => false,
    }
}

fn waited_is_cancelled_by_operator(waited: &Waited<DrainRef>) -> bool {
    match waited {
        Err(WaitError::NotCompleted(not_completed)) => {
            Reason::code(&not_completed.reason) == ReasonCode::CancelledByOperator
        }
        Ok(_) | Err(WaitError::Failed(_)) | Err(WaitError::NotRead(_)) => false,
    }
}

fn is_cancelled_by_ending<T, E, N: Reason>(outcome: &Result<T, horsies::StepError<E, N>>) -> bool {
    match outcome {
        Err(horsies::StepError::NotCompleted(not_completed)) => {
            Reason::code(&not_completed.reason) == ReasonCode::CancelledByWorkflowEnding
        }
        Ok(_) | Err(horsies::StepError::Failed(_)) => false,
    }
}

async fn wait_ending(app: &Client, run: &DrainRef, subject: &str) {
    let read = async || {
        let state = match app.state(run).await {
            Ok(state) => state,
            Err(reason) => panic!("{subject}: state: {reason}"),
        };
        match state.state {
            WorkflowRunStatus::Open(open) if open.code == WorkflowRunOpenCode::Ending => Some(()),
            _ => None,
        }
    };
    wait_until(read, STEP_BOUND, &format!("{subject} ENDING")).await;
}

async fn node_task(app: &Client, run: &DrainRef, retried: bool) -> TaskRunId {
    let subject = if retried {
        "drain_retried"
    } else {
        "drain_default"
    };
    let made = invariants::step_run_id(app, run, StepAddress::Node("node")).await;
    let made = match made {
        Some(made) => made,
        None => panic!("{subject}: the node made no run"),
    };
    task_id(made, subject)
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::DrainingNodes, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed = live_worker_id(&app, first_pid).await;
    let retried = start_run(&app, || {
        program::retried_call(
            mode,
            Label {
                label: RETRIED_LABEL.to_owned(),
            },
        )
    })
    .await;
    let default = start_run(&app, || {
        program::default_call(
            mode,
            Label {
                label: DEFAULT_LABEL.to_owned(),
            },
        )
    })
    .await;
    for label in [RETRIED_LABEL, DEFAULT_LABEL] {
        let _starts = wait_body_starts(&url, "drain", label, 1).await;
    }
    for run in [&retried, &default] {
        match app
            .cancel(
                run,
                horsies::RunningSteps::LetRunningStepsFinish,
                "flt02: let the node finish",
            )
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("cancel: {other:?}"),
        }
    }
    wait_ending(&app, &retried, "drain_retried").await;
    wait_ending(&app, &default, "drain_default").await;
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    let ends = [
        wait_for_end(&app, &retried, RECOVERED_WORK_BOUND).await,
        wait_for_end(&app, &default, RECOVERED_WORK_BOUND).await,
    ];
    for (subject, run, end) in [
        ("drain_retried", &retried, &ends[0]),
        ("drain_default", &default, &ends[1]),
    ] {
        // guarantee: G9
        assert!(is_cancelled_by_operator(end), "{subject}: {end:?}");
        let _waited = invariants::check_end_reads(
            &app,
            run,
            RunEndKind::Cancelled,
            waited_is_cancelled_by_operator,
            subject,
        )
        .await;
    }

    let retried_read = app
        .step(&retried, "node".to_owned(), program::retried_definition())
        .await
        .expect("node of drain_retried");
    match &retried_read.outcome {
        Some(outcome) => {
            // guarantee: G4
            // guarantee: R32p
            assert!(
                is_cancelled_by_ending(outcome),
                "{}: {retried_read:?}",
                retried.id()
            )
        }
        None => panic!("the retried node has no outcome"),
    }
    match &retried_read.facts {
        StepFacts::Ended(ended) => {
            // guarantee: R10
            assert_eq!(ended.end, RunEndKind::Cancelled, "{ended:?}")
        }
        other => panic!("{other}"),
    }
    let default_read = app
        .step(&default, "node".to_owned(), program::default_definition())
        .await
        .expect("node of drain_default");
    match &default_read.outcome {
        Some(outcome) => {
            // guarantee: R31p
            assert!(
                is_lost_with_worker::<Done, NoError, horsies::NodeEndReason>(outcome),
                "{default_read:?}"
            )
        }
        None => panic!("the default node has no outcome"),
    }
    match &default_read.facts {
        StepFacts::Ended(ended) => assert_eq!(ended.end, RunEndKind::Failed, "{ended:?}"),
        other => panic!("{other}"),
    }
    for run in [&retried, &default] {
        let facts = invariants::steps(&app, run).await;
        assert_eq!(facts.len(), 1, "{}: {facts:?}", run.id());
        assert!(
            !matches!(facts[0], StepFacts::Open(_)),
            "{}: {facts:?}",
            run.id()
        );
    }

    invariants::check_effects_once(&url, &effect_set(&[])).await;
    let expected_starts: BTreeMap<invariants::BodyKey, usize> = [
        (body_key("drain", RETRIED_LABEL), 1),
        (body_key("drain", DEFAULT_LABEL), 1),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;

    let retried_id = node_task(&app, &retried, true).await;
    let default_id = node_task(&app, &default, false).await;
    let retried_facts =
        invariants::attempts(&app, &program::retried_task_ref(retried_id.clone())).await;
    let default_facts =
        invariants::attempts(&app, &program::default_task_ref(default_id.clone())).await;
    check_lost_once(&retried_facts, &killed, "node of R");
    check_lost_once(&default_facts, &killed, "node of D");
    let ledger_runs = vec![
        AttemptsOfBody {
            label: body_key("drain", RETRIED_LABEL),
            attempts: retried_facts,
        },
        AttemptsOfBody {
            label: body_key("drain", DEFAULT_LABEL),
            attempts: default_facts,
        },
    ];
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    for run in [&retried, &default] {
        let _lost = invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }
    invariants::check_no_stuck_run(&app).await;
    let retried_text = invariants::read_text(&app, &retried).await;
    let default_text = invariants::read_text(&app, &default).await;
    check_fresh_read(program::definitions(mode), &url, &retried, &retried_text).await;
    check_fresh_read(program::definitions(mode), &url, &default, &default_text).await;
    drop(app);
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => flt_02_isolated, SharedAsync => flt_02_shared_async]
);
