//! End-to-end integration tests for the Rust v9 client on real PostgreSQL
//! (`TestRuntime`): reruns, reads/waits/history, feed, ops/health/check_live/
//! replay_test/web_ui, blocking client + async-context defect guard, and
//! feature-gated `tokio-postgres` / `sqlx` caller transaction adapters.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use horsies::{
    blocking, Config, Database, Definitions, DurableFunction, DurableFunctionDefinitionSpec,
    Execution, FeedStart, HorsiesDefect, HorsiesError, NoError, PageRequest, PublishedValue, Queue,
    Retention, Retry, Task, TaskDefinitionSpec, TaskWaitError, TestRuntime, WorkflowContext,
    WorkflowExecution, WorkflowResult,
};
#[cfg(any(feature = "tokio-postgres", feature = "sqlx"))]
use horsies::{BatchItem, CallAnswer, DeferredCall, Once, TransactionBatch};
use serde::{Deserialize, Serialize};

const Q: Queue = Queue::new("e2e_q", 1);
const STAGE: PublishedValue<String> = PublishedValue::new("stage");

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

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(Q, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
        .publish(STAGE)
    }

    async fn run(attempt: horsies::Attempt, input: String) -> Result<String, SampleErr> {
        let _ = attempt.publish(STAGE, format!("running:{input}")).await;
        let writer = attempt.output();
        let _ = writer.write(format!("chunk:{input}").as_bytes()).await;
        if FAIL_ONCE.swap(false, Ordering::SeqCst) {
            return Err(SampleErr::Boom { detail: input });
        }
        Ok(format!("echo:{input}"))
    }
}

struct SimpleWf;

impl DurableFunction for SimpleWf {
    const NAME: &'static str = "e2e_wf";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            None,
            Retention::days(7),
        )
        .publish(STAGE)
    }

    async fn run(ctx: WorkflowContext, input: String) -> WorkflowResult<String, NoError> {
        let _ = ctx.publish(STAGE, format!("wf:{input}")).await;
        let out = ctx
            .run_step(EchoTask::call(input))
            .await
            .expect("echo step should succeed");
        WorkflowResult::Completed(out)
    }
}

fn database_url() -> String {
    std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set")
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<EchoTask>()
        .durable_function::<SimpleWf>()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_waits_reruns_feed_ops_and_web_ui_work_on_test_runtime() {
    let runtime = TestRuntime::create(defs(), &database_url())
        .await
        .expect("TestRuntime should create");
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
        .await
        .expect("feed register should succeed");
    assert!(!reg.already_registered);
    assert!(reg.position >= pos0);

    // 2. Task failure -> rerun -> attempts + output + published reads.
    FAIL_ONCE.store(true, Ordering::SeqCst);
    let first = app
        .send(EchoTask::call("hello".to_owned()))
        .await
        .expect("send EchoTask");
    runtime.run_until_idle(100).await.expect("run failed task");
    match app.wait(&first.run, Duration::from_secs(5)).await {
        Err(TaskWaitError::Failed(SampleErr::Boom { detail })) => assert_eq!(detail, "hello"),
        other => panic!("expected Boom failure, got {other:?}"),
    }

    let attempts = app
        .attempts(&first.run)
        .await
        .expect("attempts should succeed");
    assert_eq!(attempts.len(), 1);

    let output = app
        .wait_output(&first.run, None, Duration::from_secs(5))
        .await
        .expect("wait_output should succeed");
    match output {
        horsies::OutputRead::Chunks { chunks, .. } => {
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].data, b"chunk:hello");
        }
        other => panic!("expected output chunks, got {other:?}"),
    }

    let rerun = app
        .rerun(&first.run, "retry after transient boom")
        .await
        .expect("rerun failed task should succeed");
    runtime.run_until_idle(100).await.expect("run rerun task");
    let val = app
        .wait(&rerun.run, Duration::from_secs(5))
        .await
        .expect("rerun should succeed");
    assert_eq!(val, "echo:hello");

    let pub_val = app
        .published(&rerun.run, STAGE)
        .await
        .expect("published read should succeed");
    assert_eq!(pub_val.as_deref(), Some("running:hello"));

    // 3. Workflow -> steps, step, history, end_hooks.
    let wf = app
        .start(SimpleWf::call("world".to_owned()))
        .await
        .expect("start SimpleWf");
    runtime.run_until_idle(100).await.expect("run SimpleWf");
    let wf_out = app
        .wait(&wf.run, Duration::from_secs(5))
        .await
        .expect("SimpleWf should succeed");
    assert_eq!(wf_out, "echo:world");

    let steps = app
        .steps(&wf.run, PageRequest::first(20))
        .await
        .expect("steps should succeed");
    assert!(!steps.items.is_empty());

    let hist = app
        .history(&wf.run, PageRequest::first(50))
        .await
        .expect("history should succeed");
    assert!(!hist.items.is_empty());

    let hooks = app
        .end_hooks(&wf.run)
        .await
        .expect("end_hooks should succeed");
    assert!(matches!(hooks, horsies::EndHooks::Started(v) if v.is_empty()));

    // 4. Ops: health, check_live, replay_test, database_time, web_ui.
    let _now = app.ops().database_time().await.expect("database_time");
    let health = app.ops().health().await.expect("health");
    assert!(!health.checks.is_empty());

    let replay = app.ops().replay_test(100).await.expect("replay_test");
    assert!(replay.clean());

    let web = app.ops().web_ui(false);
    let (status, body) = web.handle("GET", "/api/meta").await;
    assert_eq!(status, 200, "unexpected /api/meta body: {body}");
    assert!(
        body.contains("DISABLED"),
        "expected actions DISABLED: {body}"
    );

    // 5. Feed unregister.
    let removed = app
        .feed()
        .unregister("e2e-reader")
        .await
        .expect("feed unregister");
    assert!(!removed.already_absent);

    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_client_works_off_runtime_and_defects_on_runtime_thread() {
    let url = database_url();
    let runtime = TestRuntime::create(defs(), &url)
        .await
        .expect("TestRuntime should create");

    // Calling blocking::Client from inside a Tokio async runtime thread must panic with HorsiesDefect.
    let url_for_async = url.clone();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let client = blocking::Client::create(defs(), Config::new(Database::new(url_for_async)))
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
        let client = blocking::Client::create(defs(), Config::new(Database::new(url_for_thread)))
            .expect("blocking client should create");
        let sent = client
            .send(EchoTask::call("from-blocking".to_owned()))
            .expect("blocking send should succeed");
        client.close();
        sent.run
    });
    let run = handle.join().expect("blocking thread should succeed");
    runtime
        .run_until_idle(100)
        .await
        .expect("run task sent from blocking client");
    let answer = runtime
        .app()
        .wait(&run, Duration::from_secs(5))
        .await
        .expect("blocking-sent task should complete");
    assert_eq!(answer, "echo:from-blocking");

    runtime.close().await;
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_transaction_works_with_tokio_postgres_adapter() {
    let url = database_url();
    let runtime = TestRuntime::create(defs(), &url)
        .await
        .expect("TestRuntime should create");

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
            .expect("inline send in tokio-postgres tx");
        let keyed = htx
            .send_keyed(
                EchoTask::call("tp-keyed".to_owned()),
                Once::new("tp-k1", Duration::from_secs(3600)),
            )
            .await
            .expect("keyed send in tokio-postgres tx");
        let wf = htx
            .start(SimpleWf::call("tp-wf".to_owned()))
            .await
            .expect("start workflow in tokio-postgres tx");
        let batch = htx
            .send_batch(vec![
                BatchItem::new(EchoTask::call("tp-b1".to_owned())),
                BatchItem::new(EchoTask::call("tp-b2".to_owned())),
            ])
            .await
            .expect("unkeyed send_batch in tokio-postgres tx");
        (inline.run, keyed, wf, batch)
    };
    pg_tx.commit().await.expect("commit tokio-postgres tx");

    // Verify DeferredCall::to_text / parse round-trip.
    let parsed_untyped =
        DeferredCall::parse(&deferred_keyed.to_text()).expect("DeferredCall::parse should succeed");
    assert_eq!(parsed_untyped.to_text(), deferred_keyed.to_text());

    // Inline batch must be written immediately.
    let batch_runs = match batch_inline {
        TransactionBatch::Written(sent) => sent.answers,
        TransactionBatch::Deferred(_) => panic!("unkeyed horsies-db batch should be Written"),
    };
    assert_eq!(batch_runs.len(), 2);

    // Run engine so both inline and deferred calls apply and execute.
    runtime
        .run_until_idle(200)
        .await
        .expect("run_until_idle after tokio-postgres commit");

    let inline_out = runtime
        .app()
        .wait(&inline_run, Duration::from_secs(5))
        .await
        .expect("inline task should complete");
    assert_eq!(inline_out, "echo:tp-inline");

    match runtime
        .app()
        .call_answer(&deferred_keyed)
        .await
        .expect("call_answer keyed")
    {
        CallAnswer::Applied(sent) => {
            let out = runtime
                .app()
                .wait(&sent.run, Duration::from_secs(5))
                .await
                .expect("deferred keyed task should complete");
            assert_eq!(out, "echo:tp-keyed");
        }
        other => panic!("expected Applied for deferred_keyed, got {other:?}"),
    }

    match runtime
        .app()
        .call_answer(&deferred_wf)
        .await
        .expect("call_answer wf")
    {
        CallAnswer::Applied(started) => {
            let out = runtime
                .app()
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("deferred wf should complete");
            assert_eq!(out, "echo:tp-wf");
        }
        other => panic!("expected Applied for deferred_wf, got {other:?}"),
    }

    drop(pg_client);
    let _ = conn_task.await;
    runtime.close().await;
}

#[cfg(feature = "sqlx")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_transaction_works_with_sqlx_adapter() {
    use sqlx::Connection;

    let url = database_url();
    let runtime = TestRuntime::create(defs(), &url)
        .await
        .expect("TestRuntime should create");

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
                Once::new("sqlx-wf-1", Duration::from_secs(3600)),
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

    let inline_out = runtime
        .app()
        .wait(&inline_run, Duration::from_secs(5))
        .await
        .expect("sqlx inline task should complete");
    assert_eq!(inline_out, "echo:sqlx-inline");

    match runtime
        .app()
        .call_answer(&deferred_wf)
        .await
        .expect("call_answer sqlx wf")
    {
        CallAnswer::Applied(started) => {
            let out = runtime
                .app()
                .wait(&started.run, Duration::from_secs(5))
                .await
                .expect("sqlx deferred wf should complete");
            assert_eq!(out, "echo:sqlx-wf");
        }
        other => panic!("expected Applied for sqlx deferred wf, got {other:?}"),
    }

    conn.close().await.expect("sqlx close");
    runtime.close().await;
}
