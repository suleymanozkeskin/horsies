//! Scenario OBS-02 app database identity: the installation-id check refuses the horsies database itself, and an
//! unreachable app database does not refuse the boot.

use horsies::{
    CheckProblemCode, LiveCheckAnswer, OutboxInstallOutcome, OutboxInstallReason, Reason,
    ReasonCode, SendOutcome, WaitAnswer,
};
use horsies_e2e::harness::{
    Scenario, WORKER_STOP_BOUND, WorkerExit, live_worker_id, producer, try_wait_until,
    when_range_open,
};
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::app_database_identity::{
    self as identity, APP_DATABASE_NAME, APP_DATABASE_URL_VARIABLE, IdOut,
};
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DEPLOYMENT_PROBLEM_EXIT_CODE: i32 = 3;
const UNREACHABLE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/horsies_identity_missing";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_02_the_installation_id_check_refuses_the_horsies_database_as_an_app_database() {
    let mut scenario = Scenario::start(WORKER, "obs02_app")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::AppDatabaseIdentity,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let unreachable = scenario
        .workers
        .start(
            selection,
            "unreachable",
            &[(APP_DATABASE_URL_VARIABLE, UNREACHABLE_URL)],
        )
        .expect("the unreachable worker starts");
    let unreachable_pid = scenario.workers.pid(unreachable);
    let app = producer(identity::definitions(), &url).expect("the client");
    let _worker = live_worker_id(&app, unreachable_pid).await;
    let sent = when_range_open(async || app.send(identity::ping_call("unreachable")).await).await;
    // guarantee: O03p
    assert!(matches!(&sent, SendOutcome::Sent(_)), "send ping: {sent:?}");
    let sent_run = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send ping: {other:?}"),
    };
    let end = match app.wait(&sent_run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the unreachable ping did not complete: {other:?}"),
    };
    // guarantee: O03p
    assert_eq!(
        end,
        IdOut {
            label: "unreachable".to_owned()
        },
        "unreachable ping end"
    );

    let app_with_app_db =
        identity::client(identity::definitions(), &url, &url).expect("the app database client");
    let installed = app_with_app_db
        .ops()
        .install_outbox(APP_DATABASE_NAME)
        .await;
    // guarantee: O03p
    assert!(
        matches!(&installed, OutboxInstallOutcome::OutboxNotInstalled(_)),
        "{installed:?}"
    );
    let reason = match &installed {
        OutboxInstallOutcome::OutboxNotInstalled(reason) => reason,
        other => panic!("install_outbox: {other:?}"),
    };
    // guarantee: O03p
    assert!(
        matches!(reason, OutboxInstallReason::DeployError(_))
            && Reason::code(reason) == ReasonCode::AppDatabaseIsHorsiesDatabase,
        "{installed:?}"
    );
    let checked = app_with_app_db
        .ops()
        .check_live()
        .await
        .expect("check_live");
    let problems = match &checked {
        LiveCheckAnswer::LiveCheckFoundProblems { problems, .. } => problems,
        other => panic!("check_live: {other:?}"),
    };
    let same_problems: Vec<_> = problems
        .iter()
        .filter(|problem| problem.code == CheckProblemCode::AppDatabaseIsHorsiesDatabase)
        .collect();
    // guarantee: O03p
    assert!(
        same_problems.len() == 1 && same_problems[0].subject.text == APP_DATABASE_NAME,
        "{checked:?}"
    );
    app_with_app_db.close().await;

    let same = scenario
        .workers
        .start(selection, "same", &[(APP_DATABASE_URL_VARIABLE, &url)])
        .expect("the same worker starts");
    let stopped = try_wait_until(
        async || {
            let alive = scenario.workers.get(same).alive().expect("poll the worker");
            (!alive).then_some(())
        },
        WORKER_STOP_BOUND,
    )
    .await;
    assert!(
        stopped.is_some(),
        "the worker with the horsies database as its app database did not refuse: {}",
        scenario.workers.get(same).log_tail()
    );
    let exit = scenario
        .workers
        .get(same)
        .terminate()
        .expect("the same worker exits");
    // guarantee: O03p
    assert!(
        matches!(exit, WorkerExit::Code(DEPLOYMENT_PROBLEM_EXIT_CODE)),
        "{exit:?}: {}",
        scenario.workers.get(same).log_tail()
    );
    let lines: Vec<String> = scenario
        .workers
        .get(same)
        .log_tail()
        .lines()
        .map(str::to_owned)
        .collect();
    // guarantee: O03p
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("worker refused (APP_DATABASE_IS_HORSIES_DATABASE)")),
        "{lines:?}"
    );
    assert_eq!(
        scenario
            .workers
            .get(same)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "same left child processes"
    );

    let exit = scenario
        .workers
        .get(unreachable)
        .terminate()
        .expect("the unreachable worker stops");
    assert!(matches!(exit, WorkerExit::Code(0)), "{exit:?}");
    assert_eq!(
        scenario
            .workers
            .get(unreachable)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "unreachable left child processes"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
