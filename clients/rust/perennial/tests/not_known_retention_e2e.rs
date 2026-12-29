//! A ref that holds only the id of a run (`DurableRunRef::of_id`) names no
//! retention, and each call still finds the run in its retention class
//! (`days(30)`, not the default of 14 days): a durable body signals the run and
//! waits for its reply, and a rerun finds it inside and outside a transaction of
//! the caller. The tests run on PostgreSQL with the `TestRuntime`.

use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef,
    Execution, NoError, RefFact, ReplyAnswer, Retention, RunStop, Signal, TestRuntime,
    TestSettings, WaitAnswer, WorkflowContext, WorkflowRunId, sets::TestRuntimeReason,
};

const DAY: Duration = Duration::from_secs(86_400);
const GREET: Signal<String, String> = Signal::new("not_known_greet", 4);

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
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

struct Target;

#[perennial::workflow]
impl DurableFunction for Target {
    const NAME: &'static str = "not_known_target";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(30))
            .signal(GREET)
    }

    async fn run(ctx: WorkflowContext, _input: String) -> Result<String, RunStop<NoError>> {
        let BoundedWaitAnswer::Member(received) = ctx.wait(GREET.arrival(), DAY).await else {
            return Ok("no signal".to_owned());
        };
        let payload = received.payload.clone();
        ctx.reply(&received, format!("ack:{payload}")).await;
        Ok(payload)
    }
}

struct SenderById;

#[perennial::workflow]
impl DurableFunction for SenderById {
    const NAME: &'static str = "not_known_sender_by_id";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(7))
            .other_target(Target::definition())
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id: WorkflowRunId = input.parse().expect("valid workflow run id");
        let by_id = DurableRunRef::of_id(id);
        assert_eq!(by_id.workflow_name(), RefFact::NotKnown);
        assert_eq!(by_id.workflow_version(), RefFact::NotKnown);
        let signaled = ctx
            .signal(&by_id, GREET.with("from-of-id".to_owned()))
            .await
            .expect("signal id-only ref in 30-day class");
        match ctx.wait(ChangeOf::reply(&signaled), DAY).await {
            BoundedWaitAnswer::Member(Ok(ReplyAnswer::Replied(reply))) => Ok(reply),
            other => Ok(format!("unexpected reply wait: {other:?}")),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_body_signals_and_awaits_reply_from_id_only_ref_in_other_retention_class() {
    let database = ScratchDatabase::create("rust_live_sig");
    let defs = Definitions::new()
        .durable_function::<Target>()
        .durable_function::<SenderById>();
    let result: Result<String, TestRuntimeReason> = TestRuntime::run(
        defs,
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let target = match app.start(Target::call("t".to_owned())).await {
                perennial::StartOutcome::Started(s) => s,
                other => panic!("start target: {other:?}"),
            };
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with target waiting");
            let sender = match app
                .start(SenderById::call(target.run.id().to_string()))
                .await
            {
                perennial::StartOutcome::Started(s) => s,
                other => panic!("start sender: {other:?}"),
            };
            runtime
                .run_until_idle(100)
                .await
                .expect("idle after sender runs");
            match app.wait(&sender.run, Duration::from_secs(30)).await {
                Ok(WaitAnswer::Completed(reply)) => Ok(reply),
                other => panic!("unexpected sender outcome: {other:?}"),
            }
        },
    )
    .await;
    assert_eq!(result.expect("runtime"), "ack:from-of-id");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rerun_of_id_only_workflow_ref_outside_caller_transaction_locates_by_id() {
    let database = ScratchDatabase::create("rust_live_rerun_out");
    let defs = Definitions::new().durable_function::<Target>();
    let result: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs,
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let app = runtime.app();
            let target = match app.start(Target::call("t".to_owned())).await {
                perennial::StartOutcome::Started(s) => s,
                other => panic!("start target: {other:?}"),
            };
            let by_id = DurableRunRef::of_id(target.run.id().clone());
            let _ = app
                .cancel(
                    &by_id,
                    perennial::RunningSteps::StopRunningSteps,
                    "end-for-rerun",
                )
                .await;
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with target cancelled");
            let rerun = app.rerun(&by_id, "outside-wf").await;
            assert!(
                matches!(rerun, perennial::RerunOutcome::Rerun(_)),
                "expected Rerun, got {rerun:?}"
            );
            Ok(())
        },
    )
    .await;
    result.expect("runtime");
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rerun_of_id_only_workflow_ref_inside_caller_transaction_locates_by_id() {
    let database = ScratchDatabase::create("rust_live_rerun_tx");
    let url = database.url.clone();
    let defs = Definitions::new().durable_function::<Target>();
    let result: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs, TestSettings::new(url.clone()), async |runtime| {
            let app = runtime.app();
            let target = match app.start(Target::call("t".to_owned())).await {
                perennial::StartOutcome::Started(s) => s,
                other => panic!("start target: {other:?}"),
            };
            let by_id = DurableRunRef::of_id(target.run.id().clone());
            let _ = app
                .cancel(
                    &by_id,
                    perennial::RunningSteps::StopRunningSteps,
                    "end-for-rerun",
                )
                .await;
            runtime
                .run_until_idle(100)
                .await
                .expect("idle with target cancelled");
            let (mut pg_client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let mut pg_tx = pg_client.transaction().await.expect("begin tx");
            {
                let mut caller = app.transaction(&mut pg_tx);
                let tx_wf = caller.now().rerun(&by_id, "tx-wf").await;
                assert!(tx_wf.is_ok(), "expected RerunOnCommit, got {tx_wf:?}");
                let tx_wf_keyed = caller
                    .after_commit()
                    .rerun_keyed(
                        &by_id,
                        perennial::Once::forever("nk-rust-wf-rerun"),
                        "tx-wf-keyed",
                    )
                    .await;
                assert!(
                    tx_wf_keyed.is_ok(),
                    "expected RerunHeld, got {tx_wf_keyed:?}"
                );
            }
            pg_tx.commit().await.expect("commit tx");
            drop(pg_client);
            let _ = conn_task.await;
            Ok(())
        })
        .await;
    result.expect("runtime");
}
