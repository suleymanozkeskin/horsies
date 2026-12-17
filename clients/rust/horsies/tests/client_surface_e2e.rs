//! End-to-end integration tests for the Rust v10 client on real PostgreSQL (`TestRuntime`): reruns, reads, waits,
//! history, feed, ops/health/replay_test/web_ui, the blocking client with its async-context defect guard, and the
//! feature-gated `tokio-postgres` / `sqlx` caller transaction adapters.
//!
//! Each test makes its own database with the prefix `horsies_l3m_` and drops it at the end.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[cfg(any(feature = "tokio-postgres", feature = "sqlx"))]
use horsies::{CallAnswer, Once};
use horsies::{
    Config, Database, Definitions, DurableFunction, DurableFunctionSpec, EndHooksAnswer, Execution,
    FeedStart, HorsiesDefect, HorsiesError, NoError, OutputWaitAnswer, PageRequest,
    PublishedAnswer, PublishedValue, Queue, Retention, Retry, RunStop, Task, TaskSpec, TestRuntime,
    TestRuntimeReason, TestSettings, WaitAnswer, WaitError, WorkflowContext, blocking,
};
use serde::{Deserialize, Serialize};

/// The send that committed; any other outcome fails the test with its facts.
fn sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::SendOutcome<R, N, M>,
    what: &str,
) -> horsies::Sent<R> {
    match outcome {
        horsies::SendOutcome::Sent(sent) => sent,
        other => panic!("{what}: {other:?}"),
    }
}

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::StartOutcome<R, N, M>,
    what: &str,
) -> horsies::Started<R> {
    match outcome {
        horsies::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

/// The rerun that committed; any other outcome fails the test with its facts.
fn rerun<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::RerunOutcome<R, N, M>,
    what: &str,
) -> horsies::Rerun<R> {
    match outcome {
        horsies::RerunOutcome::Rerun(rerun) => rerun,
        other => panic!("{what}: {other:?}"),
    }
}

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const Q: Queue = Queue::new("e2e_q", 1);
const STAGE: PublishedValue<String> = PublishedValue::new("stage");

/// A scratch database of one test; dropped when it goes out of scope.
struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let name = format!("horsies_l3m_{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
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

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
enum SampleErr {
    #[horsies(code = "BOOM")]
    Boom { detail: String },
}

static FAIL_ONCE: AtomicBool = AtomicBool::new(false);

struct EchoTask;

impl Task for EchoTask {
    const NAME: &'static str = "e2e_echo";
    type Input = String;
    type Output = String;
    type Error = SampleErr;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
            .publish(STAGE)
    }

    async fn run(
        attempt: horsies::Attempt,
        input: String,
    ) -> Result<String, horsies::AttemptStop<SampleErr>> {
        echo_body(attempt, input).await
    }
}

/// The body of `EchoTask`. It writes progress, so the tests run it as a stand-in (`with_body`): the test runtime does
/// not give a registered body the retention class of its run (see `ProgressRun::ClassNotGiven`).
async fn echo_body(
    attempt: horsies::Attempt,
    input: String,
) -> Result<String, horsies::AttemptStop<SampleErr>> {
    attempt.publish(STAGE, format!("running:{input}")).await;
    attempt
        .output()
        .write(format!("chunk:{input}").as_bytes())
        .await;
    if FAIL_ONCE.swap(false, Ordering::SeqCst) {
        return Err(SampleErr::Boom { detail: input }.into());
    }
    Ok(format!("echo:{input}"))
}

struct SimpleWf;

#[horsies::workflow]
impl DurableFunction for SimpleWf {
    const NAME: &'static str = "e2e_wf";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(7))
            .publish(STAGE)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        ctx.publish(STAGE, format!("wf:{input}")).await;
        let out = ctx
            .run_step(EchoTask::call(input))
            .await
            .expect("echo step should succeed");
        Ok(out)
    }
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<EchoTask>()
        .durable_function::<SimpleWf>()
}

/// The output of a completed run; any other answer ends the test.
async fn completed<R: horsies::RunRef>(runtime: &TestRuntime, run: &R) -> R::Output
where
    R::Output: std::fmt::Debug,
    R::Error: std::fmt::Debug,
    R::EndReason: std::fmt::Debug,
{
    match runtime
        .app()
        .wait(run, Duration::from_secs(5))
        .await
        .expect("the run completes")
    {
        WaitAnswer::Completed(output) => output,
        WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_waits_reruns_feed_ops_and_web_ui_work_on_test_runtime() {
    let database = ScratchDatabase::create("surface_reads");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            runtime.with_body::<EchoTask, _, _>(echo_body);
            let app = runtime.app();

            // 1. Feed register + current position.
            let pos0 = app
                .feed()
                .current_position()
                .await
                .expect("current_position should succeed");
            let reg = app
                .feed()
                .register("e2e-reader", FeedStart::Now, Duration::from_secs(120))
                .await;
            match reg {
                horsies::RegisterOutcome::ReaderRegistered { position } => {
                    let _ = (pos0, position);
                }
                other => panic!("expected a new reader, got {other:?}"),
            }

            // 2. Task failure -> rerun -> attempts + output + published reads.
            FAIL_ONCE.store(true, Ordering::SeqCst);
            let first = sent(
                app.send(EchoTask::call("hello".to_owned())).await,
                "send EchoTask",
            );
            runtime.run_until_idle(100).await.expect("run failed task");
            match app.wait(&first.run, Duration::from_secs(5)).await {
                Err(WaitError::Failed(SampleErr::Boom { detail })) => assert_eq!(detail, "hello"),
                other => panic!("expected Boom failure, got {other:?}"),
            }

            let attempts = app
                .attempts(&first.run)
                .await
                .expect("attempts should succeed");
            assert_eq!(attempts.len(), 1);

            match app
                .wait_output(&first.run, None, Duration::from_secs(5))
                .await
                .expect("wait_output should succeed")
            {
                OutputWaitAnswer::OutputRead { chunks, .. } => {
                    assert_eq!(chunks.len(), 1);
                    assert_eq!(chunks[0].data, b"chunk:hello");
                }
                other => panic!("expected output chunks, got {other:?}"),
            }

            let rerun = rerun(
                app.rerun(&first.run, "retry after transient boom").await,
                "rerun failed task",
            );
            runtime.run_until_idle(100).await.expect("run rerun task");
            assert_eq!(completed(runtime, &rerun.run).await, "echo:hello");

            match app
                .published(&rerun.run, STAGE)
                .await
                .expect("published read should succeed")
            {
                PublishedAnswer::Published(value) => assert_eq!(value, "running:hello"),
                other => panic!("expected a published value, got {other:?}"),
            }

            // 3. Workflow -> steps, history, end_hooks.
            let wf = started(
                app.start(SimpleWf::call("world".to_owned())).await,
                "start SimpleWf",
            );
            runtime.run_until_idle(100).await.expect("run SimpleWf");
            assert_eq!(completed(runtime, &wf.run).await, "echo:world");

            let steps = app
                .steps(&wf.run, PageRequest::first(20))
                .await
                .expect("steps should succeed");
            assert!(!steps.items.is_empty());
            let history = app
                .history(&wf.run, PageRequest::first(50))
                .await
                .expect("history should succeed");
            assert!(!history.items.is_empty());
            match app
                .end_hooks(&wf.run)
                .await
                .expect("end_hooks should succeed")
            {
                EndHooksAnswer::Found(runs) => assert!(runs.is_empty()),
                other => panic!("expected the end hooks of an ended run, got {other:?}"),
            }

            // 4. Ops: health, replay_test, database_time, web_ui.
            let _now = app.ops().database_time().await.expect("database_time");
            let health = app.ops().health().await.expect("health");
            assert!(!health.checks.is_empty());
            let replay = app.ops().replay_test(100).await.expect("replay_test");
            assert!(
                matches!(replay, horsies::ReplayAnswer::ReplayClean { .. }),
                "{replay:?}"
            );
            let web = app.ops().web_ui(false);
            let (status, body) = web.handle("GET", "/api/meta").await;
            assert_eq!(status, 200, "unexpected /api/meta body: {body}");
            assert!(
                body.contains("DISABLED"),
                "expected actions DISABLED: {body}"
            );

            // 5. Feed unregister.
            let removed = app.feed().unregister("e2e-reader").await;
            assert!(
                matches!(removed, horsies::UnregisterOutcome::ReaderRemoved),
                "{removed:?}"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_client_works_off_runtime_and_defects_on_runtime_thread() {
    let database = ScratchDatabase::create("surface_blocking");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            runtime.with_body::<EchoTask, _, _>(echo_body);
            // Calling blocking::Client from inside a Tokio async runtime thread must panic with HorsiesDefect.
            let url_for_async = url.clone();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let client =
                    blocking::Client::create(defs(), Config::new(Database::new(url_for_async)))
                        .expect("blocking client should create");
                let _ = client.ops().database_time();
            }));
            let payload = panicked.expect_err("blocking call on Tokio runtime thread must panic");
            assert!(
                payload.downcast_ref::<HorsiesDefect>().is_some(),
                "expected HorsiesDefect panic payload"
            );

            // Calling blocking::Client from a plain OS thread works cleanly.
            let url_for_thread = url.clone();
            let handle = std::thread::spawn(move || {
                let client =
                    blocking::Client::create(defs(), Config::new(Database::new(url_for_thread)))
                        .expect("blocking client should create");
                let sent = sent(
                    client.send(EchoTask::call("from-blocking".to_owned())),
                    "blocking send should succeed",
                );
                client.close();
                sent.run
            });
            let run = handle.join().expect("blocking thread should succeed");
            runtime
                .run_until_idle(100)
                .await
                .expect("run task sent from blocking client");
            assert_eq!(completed(runtime, &run).await, "echo:from-blocking");
            Ok(())
        })
        .await;
    scope.expect("scope");
}

/// A registered body that writes no progress.
struct PlainTask;

impl Task for PlainTask {
    const NAME: &'static str = "e2e_plain";
    type Input = String;
    type Output = String;
    type Error = SampleErr;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }

    async fn run(
        attempt: horsies::Attempt,
        input: String,
    ) -> Result<String, horsies::AttemptStop<SampleErr>> {
        let _ = attempt;
        Ok(format!("plain:{input}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registered_body_runs_in_the_test_runtime_and_its_progress_write_is_a_defect_that_ends_the_attempt()
 {
    let database = ScratchDatabase::create("surface_registered");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<PlainTask>().task::<EchoTask>(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            let plain = sent(
                runtime.app().send(PlainTask::call("x".to_owned())).await,
                "send PlainTask",
            );
            let echo = sent(
                runtime.app().send(EchoTask::call("y".to_owned())).await,
                "send EchoTask",
            );
            runtime.run_until_idle(100).await.expect("run both");
            assert_eq!(completed(runtime, &plain.run).await, "plain:x");
            match runtime.app().wait(&echo.run, Duration::from_secs(5)).await {
                Err(horsies::WaitError::NotCompleted(not_completed)) => {
                    assert!(
                        format!("{not_completed:?}").contains("UnhandledException"),
                        "{not_completed:?}"
                    );
                }
                other => {
                    panic!("a registered body that writes progress ends the attempt, got {other:?}")
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_transaction_works_with_tokio_postgres_adapter() {
    let database = ScratchDatabase::create("surface_tokio_postgres");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let (mut pg_client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });

            let mut pg_tx = pg_client.transaction().await.expect("begin tx");
            let (inline_run, deferred_keyed, deferred_wf, batch_inline) = {
                let mut htx = runtime.app().transaction(&mut pg_tx);
                let inline = htx
                    .send(EchoTask::call("tp-inline".to_owned()))
                    .await
                    .expect("inline send in tx");
                let keyed = htx
                    .send_keyed(
                        EchoTask::call("tp-keyed".to_owned()),
                        Once::keep("tp-k1", Duration::from_secs(3600)),
                    )
                    .await
                    .expect("keyed send in tx");
                let wf = htx
                    .start(SimpleWf::call("tp-wf".to_owned()))
                    .await
                    .expect("start workflow in tx");
                let batch = htx
                    .send_batch(vec![
                        EchoTask::call("tp-b1".to_owned()),
                        EchoTask::call("tp-b2".to_owned()),
                    ])
                    .await
                    .expect("unkeyed send_batch in tx");
                (inline.run, keyed, wf, batch)
            };
            pg_tx.commit().await.expect("commit tokio-postgres tx");

            // The text of a held call reads back as the same text.
            let text = deferred_keyed.call.to_string();
            let parsed =
                horsies::DeferredCall::parse(&text).expect("the text of a held call reads back");
            match parsed {
                horsies::DeferredCall::SendKeyed(held) => assert_eq!(held.to_string(), text),
                other => panic!("the text names a keyed send, got {other:?}"),
            }

            // The unkeyed batch is written at once.
            assert_eq!(batch_inline.runs.len(), 2);

            runtime
                .run_until_idle(200)
                .await
                .expect("run_until_idle after tokio-postgres commit");
            assert_eq!(completed(runtime, &inline_run).await, "echo:tp-inline");

            match runtime
                .app()
                .call_answer(&deferred_keyed.call)
                .await
                .expect("call_answer keyed")
            {
                CallAnswer::Resolved(horsies::KeyedSendOutcome::Sent(sent)) => {
                    assert_eq!(completed(runtime, &sent.run).await, "echo:tp-keyed");
                }
                other => panic!("expected an answer for the keyed send, got {other:?}"),
            }
            match runtime
                .app()
                .call_answer(&deferred_wf.call)
                .await
                .expect("call_answer wf")
            {
                CallAnswer::Resolved(horsies::StartOutcome::Started(started)) => {
                    assert_eq!(completed(runtime, &started.run).await, "echo:tp-wf");
                }
                other => panic!("expected an answer for the start, got {other:?}"),
            }

            drop(pg_client);
            let _ = conn_task.await;
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[cfg(feature = "sqlx")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_transaction_works_with_sqlx_adapter() {
    use sqlx::Connection;

    let database = ScratchDatabase::create("surface_sqlx");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            let mut conn = sqlx::PgConnection::connect(&url)
                .await
                .expect("sqlx PgConnection connect");
            let mut sqlx_tx = conn.begin().await.expect("sqlx begin");

            let (inline_run, deferred_wf) = {
                let mut htx = runtime.app().transaction(&mut sqlx_tx);
                let inline = htx
                    .send(EchoTask::call("sqlx-inline".to_owned()))
                    .await
                    .expect("inline send in sqlx tx");
                let wf = htx
                    .start_keyed(
                        SimpleWf::call("sqlx-wf".to_owned()),
                        Once::keep("sqlx-wf-1", Duration::from_secs(3600)),
                    )
                    .await
                    .expect("start_keyed in sqlx tx");
                (inline.run, wf)
            };
            sqlx_tx.commit().await.expect("sqlx commit");

            runtime
                .run_until_idle(200)
                .await
                .expect("run_until_idle after sqlx commit");
            assert_eq!(completed(runtime, &inline_run).await, "echo:sqlx-inline");

            match runtime
                .app()
                .call_answer(&deferred_wf.call)
                .await
                .expect("call_answer sqlx wf")
            {
                CallAnswer::Resolved(horsies::KeyedStartOutcome::Started(started)) => {
                    assert_eq!(completed(runtime, &started.run).await, "echo:sqlx-wf");
                }
                other => panic!("expected an answer for the sqlx start, got {other:?}"),
            }

            conn.close().await.expect("sqlx close");
            Ok(())
        })
        .await;
    scope.expect("scope");
}
