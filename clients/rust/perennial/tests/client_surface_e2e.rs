//! End-to-end integration tests for the Rust v10 client on real PostgreSQL (`TestRuntime`): reruns, reads, waits,
//! history, feed, ops/health/replay_test/web_ui, the blocking client with its async-context defect guard, and the
//! feature-gated `tokio-postgres` / `sqlx` caller transaction adapters.
//!
//! Each test makes its own database named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX` (default `perennial_l3m_`) and drops it at the end.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[cfg(any(feature = "tokio-postgres", feature = "sqlx"))]
use perennial::Once;
use perennial::{
    Config, Database, Definitions, DurableFunction, DurableFunctionSpec, EndHooksReadAnswer,
    Execution, FeedStart, NoError, OutputWaitAnswer, PageRequest, PerennialDefect, PerennialError,
    PublishedReadAnswer, PublishedValue, Queue, Retention, Retry, RunStop, Task, TaskSpec,
    TestRuntime, TestSettings, WaitAnswer, WaitError, WorkflowContext, blocking,
    sets::TestRuntimeReason,
};
use serde::{Deserialize, Serialize};

/// The send that committed; any other outcome fails the test with its facts.
fn sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::SendOutcome<R, N, M>,
    what: &str,
) -> perennial::Sent<R> {
    match outcome {
        perennial::SendOutcome::Sent(sent) => sent,
        other => panic!("{what}: {other:?}"),
    }
}

/// The start that committed; any other outcome fails the test with its facts.
fn started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::StartOutcome<R, N, M>,
    what: &str,
) -> perennial::Started<R> {
    match outcome {
        perennial::StartOutcome::Started(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

/// The rerun that committed; any other outcome fails the test with its facts.
fn rerun<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::RerunOutcome<R, N, M>,
    what: &str,
) -> perennial::Rerun<R> {
    match outcome {
        perennial::RerunOutcome::Rerun(rerun) => rerun,
        other => panic!("{what}: {other:?}"),
    }
}

use crate::psql;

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
        let admin_url = std::env::var("PERENNIAL_TEST_DATABASE_URL")
            .expect("PERENNIAL_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("PERENNIAL_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "perennial_l3m_".to_owned());
        let name = format!("{prefix}{suffix}");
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
        let status = psql::psql()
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

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
enum SampleErr {
    #[perennial(code = "BOOM")]
    Boom { detail: String },
}

struct EchoTask;

#[perennial::task]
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
        attempt: perennial::Attempt,
        input: String,
    ) -> Result<String, perennial::AttemptStop<SampleErr>> {
        echo_body(attempt, input).await
    }
}

/// The progress that every body of `EchoTask` writes: the published stage and one output chunk.
async fn write_progress(attempt: &perennial::Attempt, input: &str) {
    attempt.publish(STAGE, format!("running:{input}")).await;
    attempt
        .output()
        .write(format!("chunk:{input}").as_bytes())
        .await;
}

/// The body of `EchoTask`. It writes progress; the tests run it as a stand-in (`with_body`) or as a registered body.
async fn echo_body(
    attempt: perennial::Attempt,
    input: String,
) -> Result<String, perennial::AttemptStop<SampleErr>> {
    write_progress(&attempt, &input).await;
    Ok(format!("echo:{input}"))
}

type EchoFuture =
    Pin<Box<dyn Future<Output = Result<String, perennial::AttemptStop<SampleErr>>> + Send>>;

/// The body of `EchoTask` that fails once with `Boom` while `fail_once` is set, and takes the switch at that
/// failure. The switch belongs to the test that made it: no other test arms or takes it.
fn echo_body_that_fails_once(
    fail_once: Arc<AtomicBool>,
) -> impl Fn(perennial::Attempt, String) -> EchoFuture + Send + Sync + 'static {
    move |attempt, input| {
        let fail_once = Arc::clone(&fail_once);
        Box::pin(async move {
            write_progress(&attempt, &input).await;
            if fail_once.swap(false, Ordering::SeqCst) {
                return Err(SampleErr::Boom { detail: input }.into());
            }
            Ok(format!("echo:{input}"))
        })
    }
}

struct SimpleWf;

#[perennial::workflow]
impl DurableFunction for SimpleWf {
    const NAME: &'static str = "e2e_wf";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline)
            .queue(Q)
            .retention(Retention::days(7))
            .publish(STAGE)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        ctx.publish(STAGE, format!("wf:{input}")).await;
        let out = ctx
            .run_step(EchoTask::step_call(input))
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
async fn completed<R: perennial::RunRef>(runtime: &TestRuntime, run: &R) -> R::Output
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

/// The web UI under `/ops` with commands, a trace link and a style sheet: its page, its facts and one command.
async fn assert_the_web_ui_under_a_mount(app: &perennial::Client) {
    use perennial::{WebUiRequest, WebUiResponse};
    const TEMPLATE: &str = "https://traces.example.com/t/{trace_id}";
    let link: perennial::TraceLink = TEMPLATE.parse().expect("a trace link");
    let web = app
        .ops()
        .web_ui(
            perennial::WebAccess::checked_by(|_| async {
                Ok(perennial::WebAccessLevel::ViewAndCommand)
            }),
            true,
        )
        .trace_link(&link)
        .style_sheet_url("/brand.css");
    let get = |path: &str| WebUiRequest {
        base_path: "/ops".to_owned(),
        ..WebUiRequest::get(path)
    };
    let text = |answer: &WebUiResponse| String::from_utf8_lossy(&answer.body).into_owned();

    let page = web.handle(get("/ops")).await;
    assert_eq!(page.status, 200, "{page:?}");
    let html = text(&page);
    assert!(html.contains("href=\"/ops/\""), "{html}");
    assert!(html.contains("href=\"/brand.css\""), "{html}");
    let is_html =
        |(name, value): &(String, String)| name == "content-type" && value.starts_with("text/html");
    assert!(page.headers.iter().any(is_html), "{:?}", page.headers);

    let meta = web.handle(get("/ops/api/meta?")).await;
    let facts: serde_json::Value = serde_json::from_slice(&meta.body).expect("the facts");
    assert_eq!(facts["base_path"], "/ops", "{facts}");
    assert_eq!(facts["trace_link_template"], TEMPLATE, "{facts}");
    assert_eq!(facts["actions"], "ENABLED", "{facts}");

    let pause = WebUiRequest {
        method: "POST".to_owned(),
        body: br#"{"reason":"a check of the web UI"}"#.to_vec(),
        ..get("/ops/api/queues/e2e_q/pause")
    };
    let refused = web.handle(pause.clone()).await;
    assert_eq!(
        refused.status,
        403,
        "a command needs its header: {}",
        text(&refused)
    );
    let with_header = |request: WebUiRequest| WebUiRequest {
        headers: vec![
            ("X-Perennial-Intent".to_owned(), "action".to_owned()),
            ("Content-Type".to_owned(), "application/json".to_owned()),
        ],
        ..request
    };
    let paused = web.handle(with_header(pause.clone())).await;
    assert_eq!(paused.status, 200, "{}", text(&paused));
    let resume = WebUiRequest {
        path: "/ops/api/queues/e2e_q/resume".to_owned(),
        ..pause
    };
    let resumed = web.handle(with_header(resume)).await;
    assert_eq!(resumed.status, 200, "{}", text(&resumed));
}

/// The status of the health route, and the names of the checks that fail.
async fn health_of(app: &perennial::Client) -> (u16, Vec<String>) {
    let access =
        perennial::WebAccess::checked_by(|_| async { Ok(perennial::WebAccessLevel::View) });
    let web = app.ops().web_ui(access, false);
    let answer = web
        .handle(perennial::WebUiRequest::get("/api/health"))
        .await;
    let body: serde_json::Value = serde_json::from_slice(&answer.body).expect("the checks");
    let checks = body["checks"].as_array().expect("a list of checks");
    let failing = checks.iter().filter(|check| check["status"] == "FAILING");
    let names = failing.map(|check| check["name"].as_str().expect("a name").to_owned());
    (answer.status, names.collect())
}

/// A run waits and no worker serves it, so the check `UNSERVED_ROUTES` fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_health_route_answers_503_with_its_checks_when_one_fails() {
    let database = ScratchDatabase::create("surface_health");
    let installed: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |_runtime| {},
    )
    .await;
    installed.expect("the schema is installed");
    let config = Config::new(Database::new(database.url.clone()));
    let app = perennial::Client::create(defs(), config).expect("a client");

    assert_eq!(health_of(&app).await, (200, Vec::new()));
    let _waits = sent(
        app.send(EchoTask::call("waits".to_owned())).await,
        "send EchoTask",
    );
    let failing = vec!["UNSERVED_ROUTES".to_owned()];
    assert_eq!(health_of(&app).await, (503, failing));
    let _closed = app.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_waits_reruns_feed_ops_and_web_ui_work_on_test_runtime() {
    let database = ScratchDatabase::create("surface_reads");
    let fail_once = Arc::new(AtomicBool::new(false));
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |runtime| {
            runtime.with_body::<EchoTask, _, _>(echo_body_that_fails_once(Arc::clone(&fail_once)));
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
                perennial::FeedRegisterOutcome::ReaderRegistered { position } => {
                    let _ = (pos0, position);
                }
                other => panic!("expected a new reader, got {other:?}"),
            }

            // 2. Task failure -> rerun -> attempts + output + published reads.
            fail_once.store(true, Ordering::SeqCst);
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
                PublishedReadAnswer::Published(value) => assert_eq!(value, "running:hello"),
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
                EndHooksReadAnswer::Found(runs) => assert!(runs.is_empty()),
                other => panic!("expected the end hooks of an ended run, got {other:?}"),
            }

            // 4. Ops: health, replay_test, database_time, web_ui.
            let _now = app.ops().database_time().await.expect("database_time");
            let health = app.ops().health().await.expect("health");
            assert!(!health.checks.is_empty());
            let replay = app.ops().replay_test(100).await.expect("replay_test");
            assert!(
                matches!(replay, perennial::ReplayAnswer::ReplayClean { .. }),
                "{replay:?}"
            );
            let web = app.ops().web_ui(
                perennial::WebAccess::checked_by(|_| async {
                    Ok(perennial::WebAccessLevel::ViewAndCommand)
                }),
                false,
            );
            let answer = web.handle(perennial::WebUiRequest::get("/api/meta")).await;
            let body = String::from_utf8_lossy(&answer.body);
            assert_eq!(answer.status, 200, "unexpected /api/meta body: {body}");
            assert!(
                body.contains("DISABLED"),
                "expected actions DISABLED: {body}"
            );
            assert_the_web_ui_under_a_mount(app).await;

            // 5. Feed unregister.
            let removed = app.feed().unregister("e2e-reader").await;
            assert!(
                matches!(removed, perennial::FeedUnregisterOutcome::ReaderRemoved),
                "{removed:?}"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

/// A codec that turns each byte over. Its flag says that the key of every value is destroyed.
struct ForgetfulCodec(Arc<AtomicBool>);

impl perennial::ValueCodec for ForgetfulCodec {
    fn encode(
        &self,
        data: &[u8],
        _context: &perennial::CodecContext,
    ) -> Result<Vec<u8>, perennial::CodecFailure> {
        Ok(data.iter().map(|byte| byte ^ 0xff).collect())
    }

    fn decode(
        &self,
        data: &[u8],
        _context: &perennial::CodecContext,
    ) -> Result<perennial::Decoded, perennial::CodecFailure> {
        Ok(match self.0.load(Ordering::SeqCst) {
            true => perennial::Decoded::KeyDestroyed,
            false => perennial::Decoded::Bytes(data.iter().map(|byte| byte ^ 0xff).collect()),
        })
    }
}

/// The number of events of the history of `run`, and the window and the reason of its one end request.
async fn events_and_end_request(
    client: &perennial::Client,
    run: &perennial::DurableRunRef<String, String, NoError>,
) -> (usize, perennial::Timestamp, perennial::EndRequestReason) {
    let history = client
        .history(run, PageRequest::first(100))
        .await
        .expect("the history is readable");
    let requests: Vec<_> = history
        .items
        .iter()
        .filter_map(|row| match &row.event {
            perennial::WorkflowRunEvent::EndRequested {
                window_ends_at,
                reason,
                ..
            } => Some((*window_ends_at, reason.clone())),
            _ => None,
        })
        .collect();
    let [(window_ends_at, reason)] = requests.as_slice() else {
        panic!("one end request is due: {requests:?}");
    };
    (history.items.len(), *window_ends_at, reason.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_says_that_the_reason_of_an_end_request_is_erased_and_stays_readable() {
    let database = ScratchDatabase::create("surface_erased_reason");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |_runtime| {
            let key_is_gone = Arc::new(AtomicBool::new(false));
            let client = perennial::Client::create(
                defs(),
                Config::new(Database::new(url.clone()))
                    .value_codec(ForgetfulCodec(Arc::clone(&key_is_gone))),
            )
            .expect("the client with the codec");
            let run = started(
                client.start(SimpleWf::call("a".to_owned())).await,
                "start SimpleWf",
            )
            .run;
            let requested = client
                .request_end(&run, Duration::from_secs(3_600), "wind down")
                .await;
            let perennial::RequestEndOutcome::EndRequestRecorded { window_ends_at } = requested
            else {
                panic!("the end request is recorded: {requested:?}");
            };
            let (events, window, reason) = events_and_end_request(&client, &run).await;
            assert_eq!(window, window_ends_at);
            assert_eq!(
                reason,
                perennial::EndRequestReason::Given("wind down".to_owned())
            );

            key_is_gone.store(true, Ordering::SeqCst);
            assert_eq!(
                events_and_end_request(&client, &run).await,
                (
                    events,
                    window_ends_at,
                    perennial::EndRequestReason::Erased(perennial::EndRequestReasonErased)
                )
            );
            client.close().await;
            Ok(())
        })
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
            // Calling blocking::Client from inside a Tokio async runtime thread must panic with PerennialDefect.
            let url_for_async = url.clone();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let client =
                    blocking::Client::create(defs(), Config::new(Database::new(url_for_async)))
                        .expect("blocking client should create");
                let _ = client.ops().database_time();
            }));
            let payload = panicked.expect_err("blocking call on Tokio runtime thread must panic");
            assert!(
                payload.downcast_ref::<PerennialDefect>().is_some(),
                "expected PerennialDefect panic payload"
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

/// The stack of the thread that calls the blocking client in the test: the default stack of a Rust
/// thread (`std::thread::Builder` with no size), the stack that a caller of the client most often has.
const BLOCKING_CALLER_THREAD_STACK_BYTES: usize = 2 * 1024 * 1024;

/// A blocking start of a workflow runs the start in the engine on the calling thread, not on a thread
/// of the process runtime. It runs on a thread of the default stack of a Rust thread (a debug build).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_start_runs_on_a_thread_of_the_default_rust_stack() {
    let database = ScratchDatabase::create("surface_blocking_stack");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |runtime| {
            runtime.with_body::<EchoTask, _, _>(echo_body);
            let handle = std::thread::Builder::new()
                .stack_size(BLOCKING_CALLER_THREAD_STACK_BYTES)
                .spawn(move || {
                    let client = blocking::Client::create(defs(), Config::new(Database::new(url)))
                        .expect("blocking client should create");
                    let run = started(
                        client.start(SimpleWf::call("blocking-stack".to_owned())),
                        "blocking start",
                    )
                    .run;
                    client.close();
                    run
                })
                .expect("the thread starts");
            let run = handle.join().expect("the blocking thread ends");
            runtime.run_until_idle(100).await.expect("run the workflow");
            assert_eq!(completed(runtime, &run).await, "echo:blocking-stack");
            Ok(())
        })
        .await;
    scope.expect("scope");
}

/// A registered body that writes no progress.
struct PlainTask;

#[perennial::task]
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
        attempt: perennial::Attempt,
        input: String,
    ) -> Result<String, perennial::AttemptStop<SampleErr>> {
        let _ = attempt;
        Ok(format!("plain:{input}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registered_body_runs_in_the_test_runtime_and_its_progress_write_reaches_the_run() {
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
            // The attempt of a test runtime run holds the retention class of its run, so a progress write is accepted.
            assert_eq!(completed(runtime, &echo.run).await, "echo:y");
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
            runtime.with_body::<EchoTask, _, _>(echo_body);
            let (mut pg_client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("tokio-postgres connect");
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });

            let mut pg_tx = pg_client.transaction().await.expect("begin tx");
            let (inline_run, held_keyed, inline_wf, wf_batch, batch_inline) = {
                let mut htx = runtime.app().transaction(&mut pg_tx);
                let inline = htx
                    .now()
                    .send(EchoTask::call("tp-inline".to_owned()))
                    .await
                    .expect("inline send in tx");
                let keyed = htx
                    .after_commit()
                    .send_keyed(
                        EchoTask::call("tp-keyed".to_owned()),
                        Once::keep("tp-k1", Duration::from_secs(3600)),
                    )
                    .await
                    .expect("keyed send in tx");
                let wf = htx
                    .now()
                    .start(SimpleWf::call("tp-wf".to_owned()))
                    .await
                    .expect("start workflow in tx");
                let wf_batch = htx
                    .now()
                    .start_batch(vec![SimpleWf::call("tp-wf-item".to_owned())])
                    .await
                    .expect("unkeyed start_batch in tx");
                let batch = htx
                    .now()
                    .send_batch(vec![
                        EchoTask::call("tp-b1".to_owned()),
                        EchoTask::call("tp-b2".to_owned()),
                    ])
                    .await
                    .expect("unkeyed send_batch in tx");
                (inline.run, keyed, wf, wf_batch, batch)
            };
            pg_tx.commit().await.expect("commit tokio-postgres tx");

            // The held call has the stored text of its verb; a text of no call is refused.
            assert!(
                held_keyed.call.to_string().starts_with("dc_"),
                "{}",
                held_keyed.call
            );
            assert!("not a held call".parse::<perennial::AnyHeldCall>().is_err());

            // The unkeyed batch is written at once.
            assert_eq!(batch_inline.runs.len(), 2);

            runtime
                .run_until_idle(200)
                .await
                .expect("run_until_idle after tokio-postgres commit");
            assert_eq!(completed(runtime, &inline_run).await, "echo:tp-inline");

            // The apply of the held keyed send is read with `held_answer`, as the flat outcome of its verb: the run that
            // it made, and the same run for the key.
            match runtime
                .app()
                .held_answer(&held_keyed.call)
                .await
                .expect("held_answer of the held keyed send")
            {
                perennial::HeldAnswer::Resolved(perennial::KeyedSendOutcome::Sent(sent)) => {
                    assert_eq!(sent.run.id(), held_keyed.run.id());
                }
                other => panic!("expected the applied keyed send, got {other:?}"),
            }
            // The text of the held call reads back by its verb, and answers the same apply with encoded refs.
            match held_keyed
                .call
                .to_string()
                .parse::<perennial::AnyHeldCall>()
                .expect("the held text parses")
            {
                perennial::AnyHeldCall::SendKeyed(parsed) => {
                    match runtime
                        .app()
                        .held_answer(&parsed)
                        .await
                        .expect("held_answer of the parsed call")
                    {
                        perennial::HeldAnswer::Resolved(perennial::KeyedSendOutcome::Sent(
                            sent,
                        )) => {
                            assert_eq!(sent.run.id(), held_keyed.run.id());
                        }
                        other => panic!("expected the applied parsed send, got {other:?}"),
                    }
                }
                other => panic!("expected the held keyed send verb, got {other:?}"),
            }
            match runtime
                .app()
                .run_for_key(EchoTask::definition(), "tp-k1")
                .await
                .expect("run_for_key after the apply")
            {
                perennial::RunForKeyAnswer::Found(perennial::KeyedRun::Ended(ended)) => {
                    assert_eq!(completed(runtime, &ended.run).await, "echo:tp-keyed");
                }
                other => panic!("expected the ended run of the held keyed send, got {other:?}"),
            }
            assert_eq!(completed(runtime, &inline_wf.run).await, "echo:tp-wf");
            assert_eq!(wf_batch.runs.len(), 1);
            assert_eq!(
                completed(runtime, &wf_batch.runs[0]).await,
                "echo:tp-wf-item"
            );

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
            runtime.with_body::<EchoTask, _, _>(echo_body);
            let mut conn = sqlx::PgConnection::connect(&url)
                .await
                .expect("sqlx PgConnection connect");
            let mut sqlx_tx = conn.begin().await.expect("sqlx begin");

            let (inline_run, deferred_wf) = {
                let mut htx = runtime.app().transaction(&mut sqlx_tx);
                let inline = htx
                    .now()
                    .send(EchoTask::call("sqlx-inline".to_owned()))
                    .await
                    .expect("inline send in sqlx tx");
                let wf = htx
                    .after_commit()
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
                .held_answer(&deferred_wf.call)
                .await
                .expect("held_answer of the held keyed start")
            {
                perennial::HeldAnswer::Resolved(perennial::KeyedStartOutcome::Started(started)) => {
                    assert_eq!(started.run.id(), deferred_wf.run.id());
                }
                other => panic!("expected the applied keyed start, got {other:?}"),
            }
            assert_eq!(completed(runtime, &deferred_wf.run).await, "echo:sqlx-wf");

            conn.close().await.expect("sqlx close");
            Ok(())
        })
        .await;
    scope.expect("scope");
}
