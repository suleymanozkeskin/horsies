//! Live PostgreSQL + worker-relay test: rerunning an id-only
//! `DurableRunRef::of_id` inside an app-outbox caller transaction carries the
//! source id and form (`WorkflowById { DurableFunction }`), is applied by the
//! relay on the Perennial database, and answers with `RefFact::NotKnown` (also
//! after `text.parse::<AnyHeldCall>()`).

use std::time::Duration;

use perennial::{
    AnyHeldCall, AppDatabase, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, DurableRunRef, EncodedWorkflowRunRef, Execution, HeldAnswer, NoError,
    OutboxInstallOutcome, RefFact, RelayWake, RerunOutcome, Retention, RunStop, RunningSteps,
    SharedAsyncProcesses, SharedProcessSpec, StartOutcome, TestRuntime, TestSettings, Worker,
    WorkflowContext, WorkflowPolicy, sets::TestRuntimeReason,
};
use perennial_test_support::checks::Checks;

const DAY: Duration = Duration::from_secs(86_400);

struct ScratchDatabase {
    admin_url: String,
    psql: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("PERENNIAL_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("PERENNIAL_TEST_PG_URL"))
            .expect("PERENNIAL_TEST_DATABASE_URL or PERENNIAL_TEST_PG_URL must be set");
        let psql = std::env::var("PERENNIAL_TEST_PSQL").unwrap_or_else(|_| "psql".to_owned());
        let prefix = std::env::var("PERENNIAL_TEST_DATABASE_PREFIX")
            .or_else(|_| std::env::var("PERENNIAL_TEST_DB_PREFIX"))
            .unwrap_or_else(|_| "perennial_notknown_".to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            psql,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(&self.psql)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            self.name
        ));
    }
}

struct Target;

#[perennial::workflow]
impl DurableFunction for Target {
    const NAME: &'static str = "id_only_rerun_target";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY).retention(Retention::days(14))
    }

    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(format!("done:{input}"))
    }
}

fn defs() -> Definitions {
    Definitions::new().durable_function::<Target>()
}

fn worker_config(url: String, app_url: String) -> Config {
    Config::new(Database::new(url))
        .app_database(AppDatabase::new(
            "orders",
            app_url,
            RelayWake::Poll(Duration::from_millis(100)),
        ))
        .worker(
            Worker::new("id_only_rerun_relay")
                .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
                    count: 1,
                    seats_per_process: 4,
                    max_drain_time: Duration::from_secs(10),
                }))
                .workflows(WorkflowPolicy::new(1)),
        )
}

fn main() {
    if std::env::args().any(|arg| arg == "--perennial-child") {
        let url = std::env::var("PERENNIAL_ID_ONLY_RERUN_MAIN_URL").expect("main url env");
        let app_url = std::env::var("PERENNIAL_ID_ONLY_RERUN_APP_URL").expect("app url env");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("child tokio runtime");
        rt.block_on(async move {
            let client = Client::create(defs(), worker_config(url, app_url)).expect("child client");
            let _ = client.serve().await;
        });
        return;
    }

    let mut asked = Checks::of_command_line();
    asked.run("id_only_rerun_app_outbox_live", || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        rt.block_on(run_test())
    });
    asked.finish();
}

async fn run_test() -> Result<(), String> {
    let database = ScratchDatabase::create("rust_idrerun_main");
    let app_database = ScratchDatabase::create("rust_idrerun_app");
    let url = database.url.clone();
    let app_url = app_database.url.clone();
    let result: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let app = runtime.app();
            let target = match app.start(Target::call("t".to_owned())).await {
                StartOutcome::Started(s) => s,
                other => panic!("start target: {other:?}"),
            };
            let by_id = DurableRunRef::of_id(target.run.id().clone());
            let _ = app
                .cancel(&by_id, RunningSteps::StopRunningSteps, "end-for-outbox")
                .await;
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with target cancelled");

            let config = Config::new(Database::new(url.clone())).app_database(AppDatabase::new(
                "orders",
                app_url.clone(),
                RelayWake::Poll(Duration::from_millis(100)),
            ));
            let client = Client::create(defs(), config).expect("producer config valid");
            let installed = client.ops().install_outbox("orders").await;
            assert!(
                matches!(installed, OutboxInstallOutcome::OutboxInstalled),
                "install_outbox: {installed:?}"
            );

            let (mut pg_client, connection) =
                tokio_postgres::connect(&app_url, tokio_postgres::NoTls)
                    .await
                    .expect("tokio-postgres connect");
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let mut pg_tx = pg_client.transaction().await.expect("begin tx");
            let held = {
                let mut caller = client.transaction_in(&mut pg_tx, "orders");
                caller
                    .after_commit()
                    .rerun(&by_id, "id-only-outbox")
                    .await
                    .expect("held id-only rerun in app outbox")
            };
            pg_tx.commit().await.expect("commit app outbox tx");
            drop(pg_client);
            let _ = conn_task.await;

            // Set env vars for the child processes spawned by `worker_client.serve()`.
            // SAFETY: set before spawning `serve` and read only by child processes.
            unsafe {
                std::env::set_var("PERENNIAL_ID_ONLY_RERUN_MAIN_URL", &url);
                std::env::set_var("PERENNIAL_ID_ONLY_RERUN_APP_URL", &app_url);
            }
            let worker_client = Client::create(defs(), worker_config(url.clone(), app_url.clone()))
                .expect("worker client valid");
            let serve_task = tokio::spawn(async move {
                let _ = worker_client.serve().await;
            });

            let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
            let rerun = loop {
                match client.held_answer(&held.call).await {
                    Ok(HeldAnswer::Resolved(RerunOutcome::Rerun(rerun))) => break rerun,
                    Ok(HeldAnswer::CallNotCommittedYet) | Ok(HeldAnswer::CallNotYetApplied) => {
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "timed out waiting for relay to apply id-only outbox rerun"
                        );
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    other => panic!("unexpected held_answer: {other:?}"),
                }
            };
            assert_eq!(rerun.run.id(), held.run.id(), "{rerun:?}");
            assert!(matches!(rerun.run.workflow_name(), RefFact::NotKnown));
            assert!(matches!(rerun.run.workflow_version(), RefFact::NotKnown));

            let parsed = match held.call.to_string().parse::<AnyHeldCall>() {
                Ok(AnyHeldCall::RerunWorkflow(call)) => call,
                Ok(other) => panic!("expected RerunWorkflow, got {other:?}"),
                Err(err) => panic!("parse deferred id-only rerun: {err:?}"),
            };
            match client.held_answer(&parsed).await {
                Ok(HeldAnswer::Resolved(RerunOutcome::Rerun(parsed_rerun))) => {
                    let EncodedWorkflowRunRef::DurableFunction(wf_ref) = parsed_rerun.run else {
                        panic!("expected DurableFunction ref from WorkflowById");
                    };
                    assert_eq!(wf_ref.id(), held.run.id());
                    assert!(matches!(wf_ref.workflow_name(), RefFact::NotKnown));
                    assert!(matches!(wf_ref.workflow_version(), RefFact::NotKnown));
                }
                other => panic!("unexpected parsed held_answer: {other:?}"),
            }

            serve_task.abort();
            client.close().await;
            Ok(())
        })
        .await;
    result.map_err(|reason| format!("runtime: {reason:?}"))
}
