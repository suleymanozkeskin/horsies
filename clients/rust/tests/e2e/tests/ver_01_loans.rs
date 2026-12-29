//! Scenario VER-01: a patch keeps runs that began before the deploy on their old path and puts new runs on the new
//! one; `replay_test` of the new build is clean before the deploy.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use perennial::{
    ReplayAnswer, RunEndKind, SignalDelivery, SignalOutcome, StartOutcome, StepFacts, StepKind,
    WaitAnswer, WorkflowRunEvent,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, when_range_open};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set};
use perennial_e2e::obs_ver_helpers::{check_fresh_app_reads, task_run_refs, wait_suspended_in};
use perennial_e2e::programs::loans::{self, APPROVAL, Approval, Disbursed, Loan, LoanRunRef};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(60);
const OLD_LOANS: [&str; 2] = ["L1", "L2"];
const NEW_LOAN: &str = "L3";
const ALL_LOANS: [&str; 3] = ["L1", "L2", "L3"];

async fn wait_at_approval(app: &perennial::Client, run: &LoanRunRef, what: &str) {
    wait_suspended_in(app, run, StepKind::WaitForFirst, what).await;
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let build1 = scenario
        .workers
        .start(
            Selection {
                program: Program::Loans,
                mode,
                build: Build::LoansUnpatched,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let build1_pid = scenario.workers.pid(build1);
    let app_old =
        producer(loans::definitions(mode, Build::LoansUnpatched), &url).expect("the old producer");
    let app_new =
        producer(loans::definitions(mode, Build::LoansPatched), &url).expect("the new producer");
    let build1_id = live_worker_id(&app_old, build1_pid).await;

    let mut runs: BTreeMap<&str, LoanRunRef> = BTreeMap::new();
    for loan in OLD_LOANS {
        let call = loans::loan_application_call(
            mode,
            Build::LoansUnpatched,
            Loan {
                loan_id: loan.to_owned(),
            },
        );
        let started = when_range_open(async || app_old.start(call.clone()).await).await;
        let started = match started {
            StartOutcome::Started(started) => started,
            other => panic!("start loan {loan} on build 1: {other:?}"),
        };
        let _previous = runs.insert(loan, started.run);
    }
    for loan in OLD_LOANS {
        let run = runs.get(loan).expect("old loan run");
        wait_at_approval(
            &app_old,
            run,
            &format!("{loan} waiting for its approval on build 1"),
        )
        .await;
    }

    // replay_test of build 2, run in a process that is no worker, answers clean: it tested both open runs.
    match app_new.ops().replay_test(100).await {
        Ok(ReplayAnswer::ReplayClean { report }) => {
            // guarantee: D43p
            assert_eq!(report.tested as usize, OLD_LOANS.len(), "{report:?}");
            // guarantee: C25p
            assert_eq!(report.not_tested, 0, "{report:?}");
            // guarantee: C27p
            assert!(report.could_not_test.is_empty(), "{report:?}");
            // The Rust ReplayReport has no `groups` field: a clean answer carries no group by its type.
        }
        other => panic!("replay_test was not clean: {other:?}"),
    }

    // The deploy: build 1 drains, build 2 starts; the third loan begins on build 2.
    let _exit = scenario
        .workers
        .get(build1)
        .terminate()
        .expect("build 1 stops");
    let build2 = scenario
        .workers
        .start(
            Selection {
                program: Program::Loans,
                mode,
                build: Build::LoansPatched,
            },
            "build2",
            &[],
        )
        .expect("the build2 worker starts");
    let build2_pid = scenario.workers.pid(build2);
    let build2_id = live_worker_id(&app_new, build2_pid).await;
    let new_call = loans::loan_application_call(
        mode,
        Build::LoansPatched,
        Loan {
            loan_id: NEW_LOAN.to_owned(),
        },
    );
    let started = match when_range_open(async || app_new.start(new_call.clone()).await).await {
        StartOutcome::Started(started) => started,
        other => panic!("start loan L3 on build 2: {other:?}"),
    };
    let _previous = runs.insert(NEW_LOAN, started.run.clone());
    wait_at_approval(
        &app_new,
        &started.run,
        &format!("{} waiting for its approval on build 2", NEW_LOAN),
    )
    .await;

    for loan in ALL_LOANS {
        let run = runs.get(loan).expect("loan run");
        let sent = app_new
            .signal(
                run,
                APPROVAL.with_match_key(
                    Approval {
                        approver: format!("approver-{loan}"),
                    },
                    loan,
                ),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {loan}: {other:?}"),
        }
    }

    let mut ends: Vec<(LoanRunRef, String)> = Vec::new();
    for loan in ALL_LOANS {
        let run = runs.get(loan).expect("loan run");
        let expected = Disbursed {
            loan_id: loan.to_owned(),
            approver: format!("approver-{loan}"),
        };
        match app_new.wait(run, END_BOUND).await {
            Ok(WaitAnswer::Completed(value)) => {
                // guarantee: D30p
                assert_eq!(value, expected, "{loan}")
            }
            other => panic!("loan {loan} ended with {other:?}"),
        }
        let expected_text = completed_text(&expected);
        invariants::check_workflow_end(&app_new, run, RunEndKind::Completed, &expected_text).await;
        ends.push((run.clone(), expected_text));
    }
    check_fresh_app_reads(loans::definitions(mode, Build::LoansPatched), &url, &ends).await;

    // The path of each run: the runs that began on build 1 ran no fraud check and recorded no patch value; the run
    // that began on build 2 recorded the patch value and ran the fraud check between the credit check and the wait.
    let old_path = vec![StepKind::Task, StepKind::WaitForFirst, StepKind::Task];
    let new_path = vec![
        StepKind::Task,
        StepKind::RecordedValue,
        StepKind::Task,
        StepKind::WaitForFirst,
        StepKind::Task,
    ];
    for loan in OLD_LOANS {
        let run = runs.get(loan).expect("old loan run");
        let path: Vec<StepKind> = invariants::steps(&app_new, run)
            .await
            .iter()
            .map(StepFacts::kind)
            .collect();
        // guarantee: D57p
        assert_eq!(path, old_path, "{loan}");
    }
    let new_run = runs.get(NEW_LOAN).expect("new loan run");
    let new_steps = invariants::steps(&app_new, new_run).await;
    let new_path_actual: Vec<StepKind> = new_steps.iter().map(StepFacts::kind).collect();
    assert_eq!(new_path_actual, new_path, "{}", NEW_LOAN);
    match &new_steps[1] {
        StepFacts::Ended(ended) => {
            assert_eq!(ended.end, RunEndKind::Completed, "the patch step")
        }
        other => panic!("the patch step is not ended: {other}"),
    }

    // history: no run quarantined; the signal was delivered to the open wait once.
    for loan in ALL_LOANS {
        let run = runs.get(loan).expect("loan run");
        let events = invariants::history(&app_new, run).await;
        assert!(
            !events
                .iter()
                .any(|row| matches!(&row.event, WorkflowRunEvent::Quarantined { .. })),
            "{loan}: a run is quarantined"
        );
        invariants::check_signals_once(
            &app_new,
            run,
            &[(
                SignalDelivery::Delivered,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;
        invariants::check_origin(&app_new, run, &perennial::Origin::SentByCaller).await;
    }

    // The deploy: the old runs ran their first wake-ups on the worker of build 1 and every later one on build 2.
    for loan in OLD_LOANS {
        let run = runs.get(loan).expect("old loan run");
        let rows = invariants::history(&app_new, run).await;
        let workers: Vec<perennial::WorkerId> = rows
            .into_iter()
            .filter_map(|row| match row.event {
                WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
                _ => None,
            })
            .collect();
        let on_build1: Vec<perennial::WorkerId> = workers
            .iter()
            .filter(|worker| **worker == build1_id)
            .cloned()
            .collect();
        assert!(
            !on_build1.is_empty(),
            "{loan}: no wake-up on build 1: {workers:?}"
        );
        assert!(
            on_build1.len() < workers.len(),
            "{loan}: no wake-up on build 2: {workers:?}"
        );
        let mut expected = on_build1.clone();
        expected.extend(std::iter::repeat_n(
            build2_id.clone(),
            workers.len() - on_build1.len(),
        ));
        assert_eq!(workers, expected, "{loan}");
    }
    let new_events = invariants::history(&app_new, new_run).await;
    let new_workers: HashSet<perennial::WorkerId> = new_events
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    assert_eq!(new_workers, HashSet::from([build2_id.clone()]));

    // effects_once and bodies_bounded: each check and each disbursement ran once.
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("credit", &ALL_LOANS),
            ("fraud", &[NEW_LOAN]),
            ("disburse", &ALL_LOANS),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for loan in ALL_LOANS {
        let _ = starts.insert(body_key("credit", loan), 1);
        let _ = starts.insert(body_key("disburse", loan), 1);
    }
    let _ = starts.insert(body_key("fraud", NEW_LOAN), 1);
    invariants::check_body_starts(&url, &starts).await;

    // history_matches_effects: one attempt for each body start, completed.
    let mut bodies: Vec<AttemptsOfBody> = Vec::new();
    for loan in OLD_LOANS {
        let run = runs.get(loan).expect("old loan run");
        let credit = task_run_refs(&app_new, run, &[1], loans::check_ref).await;
        let disburse = task_run_refs(&app_new, run, &[3], loans::disburse_ref).await;
        bodies.push(AttemptsOfBody {
            label: body_key("credit", loan),
            attempts: invariants::attempts(&app_new, &credit[0]).await,
        });
        bodies.push(AttemptsOfBody {
            label: body_key("disburse", loan),
            attempts: invariants::attempts(&app_new, &disburse[0]).await,
        });
    }
    let credit = task_run_refs(&app_new, new_run, &[1], loans::check_ref).await;
    let fraud = task_run_refs(&app_new, new_run, &[3], loans::check_ref).await;
    let disburse = task_run_refs(&app_new, new_run, &[5], loans::disburse_ref).await;
    bodies.push(AttemptsOfBody {
        label: body_key("credit", NEW_LOAN),
        attempts: invariants::attempts(&app_new, &credit[0]).await,
    });
    bodies.push(AttemptsOfBody {
        label: body_key("fraud", NEW_LOAN),
        attempts: invariants::attempts(&app_new, &fraud[0]).await,
    });
    bodies.push(AttemptsOfBody {
        label: body_key("disburse", NEW_LOAN),
        attempts: invariants::attempts(&app_new, &disburse[0]).await,
    });
    check_attempts_match_ledger(&url, &bodies, &[]).await;
    invariants::check_no_stuck_run(&app_new).await;

    app_old.close().await;
    app_new.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => ver_01_isolated, SharedAsync => ver_01_shared_async]
);
