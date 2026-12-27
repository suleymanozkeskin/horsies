//! Scenario OBS-02 app database identity: the installation-id check refuses the Perennial database itself, and an
//! unreachable app database does not refuse the boot.

use perennial::{
    CheckProblemCode, LiveCheckAnswer, OutboxInstallOutcome, Reason, ReasonCode, SendOutcome,
    WaitAnswer, sets::OutboxInstallReason,
};
use perennial_e2e::harness::{
    Scenario, WORKER_STOP_BOUND, WorkerExit, WorkerStart, live_worker_id, producer, try_wait_until,
    when_range_open, worker_start,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::app_database_identity::{
    self as identity, APP_DATABASE_NAME, APP_DATABASE_URL_VARIABLE, IdOut,
};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DEPLOYMENT_PROBLEM_EXIT_CODE: i32 = 3;
const UNREACHABLE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/perennial_identity_missing";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_02_the_installation_id_check_refuses_the_perennial_database_as_an_app_database() {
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
            && Reason::code(reason) == ReasonCode::AppDatabaseIsEngineDatabase,
        "{installed:?}"
    );
    let checked = app_with_app_db
        .ops()
        .check_live()
        .await
        .expect("check_live");
    let problems = match &checked {
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => [problems.as_slice(), findings.as_slice()].concat(),
        other => panic!("check_live: {other:?}"),
    };
    let same_problems: Vec<_> = problems
        .iter()
        .filter(|problem| problem.code == CheckProblemCode::AppDatabaseIsEngineDatabase)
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
        "the worker with the Perennial database as its app database did not refuse: {}",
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
            .any(|line| line.starts_with("worker refused (APP_DATABASE_IS_ENGINE_DATABASE)")),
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

/// The TCP host that a database URL names.
fn host_of(url: &str) -> String {
    let config: tokio_postgres::Config = url.parse().expect("the database URL parses");
    match config.get_hosts() {
        [tokio_postgres::config::Host::Tcp(host)] => host.clone(),
        other => panic!("the URL does not name one TCP host: {other:?}"),
    }
}

/// The URL of the same database with the other name of the loopback host: a comparison of the two URLs, as text or by
/// host, port and database name, finds two databases.
fn url_by_another_host_name(url: &str) -> String {
    let host = host_of(url);
    let other = match host.as_str() {
        "127.0.0.1" => "localhost",
        "localhost" => "127.0.0.1",
        _ => panic!("the scenario server is not on the loopback address: {host}"),
    };
    url.replacen(&host, other, 1)
}

/// What the database behind `url` is for the server: the start of the server process and the id of the database.
async fn database_behind(url: &str) -> String {
    ledger::connect(url)
        .await
        .expect("the database connection")
        .query_one(
            "SELECT pg_postmaster_start_time()::text || ' ' || oid FROM pg_database \
             WHERE datname = current_database()",
            &[],
        )
        .await
        .expect("read what the database is")
        .get(0)
}

/// The app database URL differs from the Perennial URL in its text and reaches the same database. The two databases are
/// compared by the installation ids that they hold, so the install of the outbox, the live check and the start of a
/// worker refuse it, and no outbox is written into the Perennial database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_02_the_perennial_database_under_another_url_is_refused_as_an_app_database() {
    let mut scenario = Scenario::start(WORKER, "obs02_other_url")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let other_url = url_by_another_host_name(&url);
    assert_ne!(host_of(&other_url), host_of(&url));
    assert_eq!(
        database_behind(&other_url).await,
        database_behind(&url).await
    );

    // A worker installs the Perennial schema, with the installation id of the database.
    let selection = Selection::standard(Program::AppDatabaseIdentity, Mode::SharedAsync);
    let setup = scenario
        .workers
        .start(
            selection,
            "setup",
            &[(APP_DATABASE_URL_VARIABLE, UNREACHABLE_URL)],
        )
        .expect("the setup worker starts");
    let app = identity::client(identity::definitions(), &url, &other_url).expect("the client");
    let _setup_id = live_worker_id(&app, scenario.workers.pid(setup)).await;
    let _setup_exit = scenario
        .workers
        .get(setup)
        .terminate()
        .expect("the setup worker stops");

    let installed = app.ops().install_outbox(APP_DATABASE_NAME).await;
    // guarantee: O03p
    assert!(
        matches!(
            &installed,
            OutboxInstallOutcome::OutboxNotInstalled(reason @ OutboxInstallReason::DeployError(_))
                if Reason::code(reason) == ReasonCode::AppDatabaseIsEngineDatabase
        ),
        "install_outbox on the Perennial database under {other_url}: {installed:?}"
    );
    let outbox_is_there: bool = ledger::connect(&url)
        .await
        .expect("the Perennial database connection")
        .query_one(
            "SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL",
            &[],
        )
        .await
        .expect("look for an outbox in the Perennial database")
        .get(0);
    assert!(!outbox_is_there);

    let checked = app.ops().check_live().await.expect("check_live");
    let same: Vec<&str> = match &checked {
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => problems
            .iter()
            .chain(findings.iter())
            .filter(|problem| problem.code == CheckProblemCode::AppDatabaseIsEngineDatabase)
            .map(|problem| problem.subject.text.as_str())
            .collect(),
        other => panic!("check_live: {other:?}"),
    };
    // guarantee: O03p
    assert_eq!(
        same,
        [APP_DATABASE_NAME],
        "check_live with the Perennial database under {other_url}: {checked:?}"
    );

    let refused = scenario
        .workers
        .start(
            selection,
            "other-url",
            &[(APP_DATABASE_URL_VARIABLE, &other_url)],
        )
        .expect("the worker with the other URL starts");
    let worker = scenario.workers.get(refused);
    let started = worker_start(worker).await;
    let log = worker.log_tail();
    // guarantee: O03p
    assert_eq!(
        started,
        WorkerStart::Exited(WorkerExit::Code(DEPLOYMENT_PROBLEM_EXIT_CODE)),
        "a worker with the Perennial database under {other_url}: {log}"
    );
    // guarantee: O03p
    assert!(
        log.lines()
            .any(|line| line.starts_with("worker refused (APP_DATABASE_IS_ENGINE_DATABASE)")),
        "{log}"
    );
    assert_eq!(
        worker.leaked_children().expect("read the process table"),
        Vec::<u32>::new()
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
