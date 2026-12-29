//! Scenario OBS-02: deploy checks. `ops().check_live` with open runs that a deploy would break, a database URL that
//! the configuration refuses, a port with no server, and work that no live worker serves.
//!
//! The command line `check --live` of a Rust program (`perennial::cli::run`) is the scenario `cli_01_commands`: its exit
//! codes 0/1/2/3 and its output lines. This scenario checks the in-process causes that the command reports (malformed
//! URL, refused URL setting, unreachable port) through `Client::create` and `ops().check_live`.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    CancelScope, CheckProblemCode, CheckSeverity, Client, CommandOutcome, Config, Database, Reason,
    ReasonCode, RunEndKind, SendOutcome, SignalOutcome, StartOutcome, StepKind, WaitAnswer,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, when_range_open};
use perennial_e2e::invariants::{self, completed_text, effect_set};
use perennial_e2e::obs_ver_helpers::{
    CheckRow, check_fresh_app_reads, program_problem_rows, route_problems, server_problems,
    wait_suspended_in,
};
use perennial_e2e::programs::deploy_check::{
    self, FILE_PERMIT_TASK_NAME, Filed, LOOKUP_TASK_NAME, PERMIT_WORKFLOW, Permit, PermitReviewRef,
    VERDICT_SIGNAL, Verdict,
};
use perennial_e2e::selection::{Build, Mode, Program, Selection};
use perennial_program_test_support::database::url_with_query_parameter;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(60);
const UNREACHABLE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/perennial";
const P1: &str = "P1";
const P2: &str = "P2";

async fn run_scenario() {
    let mut scenario = Scenario::start(WORKER, "obs02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker_selection = Selection {
        program: Program::DeployCheck,
        mode: Mode::SharedAsync,
        build: Build::DeploySharedWorker,
    };
    let worker = scenario
        .workers
        .start(worker_selection, "w3", &[])
        .expect("the shared async worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployPermit),
        &url,
    )
    .expect("the permit producer");
    let app_notice = producer(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployNotice),
        &url,
    )
    .expect("the notice producer");
    let _ = live_worker_id(&app, worker_pid).await;

    // The test server has settings of its own that the live check names (they have the subject `server`); they are the
    // same in every check of this scenario. Every other problem belongs to the program.
    let baseline = server_problems(&app.ops().check_live().await.expect("check_live"));
    let mut runs: BTreeMap<&str, PermitReviewRef> = BTreeMap::new();
    for label in [P1, P2] {
        let started = when_range_open(async || {
            app.start(deploy_check::permit_review_call(Permit {
                permit_id: label.to_owned(),
            }))
            .await
        })
        .await;
        let run = match started {
            StartOutcome::Started(started) => started.run,
            other => panic!("start permit {label}: {other:?}"),
        };
        let _previous = runs.insert(label, run.clone());
        wait_suspended_in(
            &app,
            &run,
            StepKind::WaitForFirst,
            &format!("{label} waiting for its verdict"),
        )
        .await;
    }

    // check_live of the build that the runs were made on: nothing beyond the server's own settings. Of the build that
    // drops their version, their signal and the tasks that they wait on: one problem for each, with its subject.
    let same_build = app.ops().check_live().await.expect("same build check_live");
    // guarantee: K9
    assert_eq!(server_problems(&same_build), baseline);
    // guarantee: C18p
    assert_eq!(program_problem_rows(&same_build), Vec::<CheckRow>::new());

    let dropping = app_notice
        .ops()
        .check_live()
        .await
        .expect("dropping build check_live");
    // guarantee: C20p
    assert_eq!(server_problems(&dropping), baseline);
    let removed = program_problem_rows(&dropping);
    let workflow_version = format!("workflow {} version 1", PERMIT_WORKFLOW);
    let other_targets = format!("{workflow_version} waits on it; this build does not declare it");
    let expected_removed = vec![
        (
            CheckProblemCode::VersionWithOpenRunsRemoved,
            "PROBLEM",
            workflow_version,
            "2 open runs; this build does not declare the version".to_owned(),
        ),
        (
            CheckProblemCode::AwaitedSignalRemoved,
            "PROBLEM",
            format!("workflow {} signal {}", PERMIT_WORKFLOW, VERDICT_SIGNAL),
            "2 runs await it; this build does not declare it".to_owned(),
        ),
        (
            CheckProblemCode::ReferencedTaskRemoved,
            "PROBLEM",
            FILE_PERMIT_TASK_NAME.to_owned(),
            other_targets.clone(),
        ),
        (
            CheckProblemCode::ReferencedTaskRemoved,
            "PROBLEM",
            LOOKUP_TASK_NAME.to_owned(),
            other_targets,
        ),
    ];
    // guarantee: C21p
    assert_eq!(removed, expected_removed);

    // Another service declares the signal of the running build with no match key. Its live check names the difference.
    let app_other = producer(deploy_check::other_service_definitions(), &url)
        .expect("the producer of the other service");
    let other_service = program_problem_rows(
        &app_other
            .ops()
            .check_live()
            .await
            .expect("check_live of the other service"),
    );
    let rules: Vec<&CheckRow> = other_service
        .iter()
        .filter(|row| row.0 == CheckProblemCode::SignalMatchKeyRuleChanged)
        .collect();
    assert_eq!(
        rules,
        [&(
            CheckProblemCode::SignalMatchKeyRuleChanged,
            "FINDING",
            format!("workflow {PERMIT_WORKFLOW} signal {VERDICT_SIGNAL}"),
            "the registry holds the match key rule REQUIRED, this build declares NOT_TAKEN"
                .to_owned(),
        )],
        "{other_service:?}"
    );

    // GAP: the CLI `perennial check --live` commands of the Python scenario do not exist in this crate. The same
    // causes are checked in process: a URL that the configuration refuses never reaches the database, and a port
    // with no server is a transient fault of the connect.
    let scheme = Client::create(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployPermit),
        Config::new(Database::new(
            "postgresql+psycopg://postgres@127.0.0.1:55433/postgres",
        )),
    );
    match scheme {
        Ok(_) => panic!("the driver-scheme URL was accepted"),
        Err(invalid) => {
            // guarantee: K10
            assert!(
                invalid
                    .detail
                    .contains("invalid database_url scheme \"postgresql+psycopg\""),
                "{invalid}"
            )
        }
    }
    let keepalives_url = url_with_query_parameter(&url, "keepalives", "1")
        .expect("the scenario URL takes a query parameter");
    let setting = Client::create(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployPermit),
        Config::new(Database::new(keepalives_url)),
    );
    match setting {
        Ok(_) => panic!("the keepalives URL was accepted"),
        Err(invalid) => assert!(
            invalid
                .detail
                .contains("the parameter keepalives is refused"),
            "{invalid}"
        ),
    }
    let unreachable = producer(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployPermit),
        UNREACHABLE_URL,
    )
    .expect("the unreachable producer config");
    match unreachable.ops().check_live().await {
        Err(reason) => assert_eq!(reason.code(), ReasonCode::DatabaseUnreachable, "{reason:?}"),
        Ok(answer) => panic!("the unreachable check_live answered {answer:?}"),
    }
    unreachable.close().await;

    // Work that no live worker serves. The live worker has shared async children only: a task of the isolated route
    // waits, and the check says so. After the worker stops, a task of the shared async route waits too.
    let registrar_selection = Selection {
        program: Program::DeployCheck,
        mode: Mode::SharedAsync,
        build: Build::DeployPermit,
    };
    let registrar = scenario
        .workers
        .start(registrar_selection, "registrar", &[])
        .expect("the registrar worker starts");
    let registrar_pid = scenario.workers.pid(registrar);
    let _ = live_worker_id(&app, registrar_pid).await;
    let _exit = scenario
        .workers
        .get(registrar)
        .terminate()
        .expect("the registrar stops");
    let isolated = app
        .send(deploy_check::isolated_report_call(Permit {
            permit_id: "R1".to_owned(),
        }))
        .await;
    let isolated_run = match isolated {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send isolated_report: {other:?}"),
    };
    let with_worker = app
        .ops()
        .check_live()
        .await
        .expect("check_live with worker");
    let with_routes = route_problems(&with_worker);
    let with_keys: Vec<String> = with_routes.keys().cloned().collect();
    assert_eq!(with_keys, vec!["queue default ISOLATED".to_owned()]);
    let isolated_problem = with_routes
        .get("queue default ISOLATED")
        .expect("the isolated route problem");
    assert!(
        isolated_problem
            .detail
            .contains("no live worker serves the route"),
        "{}",
        isolated_problem.detail
    );
    assert_eq!(isolated_problem.severity, CheckSeverity::Finding);

    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the shared worker stops");
    let shared = app
        .send(deploy_check::lookup_call(Permit {
            permit_id: "R2".to_owned(),
        }))
        .await;
    let shared_run = match shared {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send lookup: {other:?}"),
    };
    let without_worker = app
        .ops()
        .check_live()
        .await
        .expect("check_live without worker");
    let without_routes = route_problems(&without_worker);
    assert_eq!(
        without_routes.keys().cloned().collect::<Vec<_>>(),
        vec![
            "queue default ISOLATED".to_owned(),
            "queue default SHARED_ASYNC".to_owned()
        ]
    );

    // The worker comes back: the waiting task is served, the verdicts complete both permits, and the task of the
    // isolated route, which nobody serves, is cancelled.
    let worker2_selection = Selection {
        program: Program::DeployCheck,
        mode: Mode::SharedAsync,
        build: Build::DeploySharedWorker,
    };
    let worker2 = scenario
        .workers
        .start(worker2_selection, "w3b", &[])
        .expect("the returning shared worker starts");
    let worker2_pid = scenario.workers.pid(worker2);
    let _ = live_worker_id(&app, worker2_pid).await;
    match app.wait(&shared_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(_)) => {}
        other => panic!("the waiting lookup task ended with {other:?}"),
    }
    for label in [P1, P2] {
        let run = runs.get(label).expect("permit run");
        let sent = app
            .signal(
                run,
                deploy_check::VERDICT.with_match_key(
                    Verdict {
                        officer: format!("officer-{label}"),
                    },
                    label,
                ),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {label}: {other:?}"),
        }
    }
    let mut ends: Vec<(PermitReviewRef, String)> = Vec::new();
    for label in [P1, P2] {
        let run = runs.get(label).expect("permit run");
        let expected = Filed {
            permit_id: label.to_owned(),
            officer: format!("officer-{label}"),
        };
        match app.wait(run, END_BOUND).await {
            Ok(WaitAnswer::Completed(value)) => assert_eq!(value, expected, "{label}"),
            other => panic!("permit {label} ended with {other:?}"),
        }
        let expected_text = completed_text(&expected);
        invariants::check_workflow_end(&app, run, RunEndKind::Completed, &expected_text).await;
        ends.push((run.clone(), expected_text));
    }
    check_fresh_app_reads(
        deploy_check::definitions(Mode::SharedAsync, Build::DeployPermit),
        &url,
        &ends,
    )
    .await;

    let cancelled = app
        .cancel(
            &isolated_run,
            CancelScope::StopIfRunning,
            "no worker serves the isolated route",
        )
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    invariants::check_effects_once(
        &url,
        &effect_set(&[("lookup", &["P1", "P2", "R2"]), ("file", &["P1", "P2"])]),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    let final_check = app.ops().check_live().await.expect("final check_live");
    assert_eq!(program_problem_rows(&final_check), Vec::<CheckRow>::new());

    app.close().await;
    app_notice.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_02_check_live_names_what_a_deploy_would_break_and_the_command_exits_by_the_kind_of_problem()
 {
    run_scenario().await;
}
