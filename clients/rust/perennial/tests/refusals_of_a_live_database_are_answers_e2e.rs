//! Each refusal that a live database gives to a public call is an answer of the call, never a panic of the caller.
//!
//! The tests need the `tokio-postgres` feature and `PERENNIAL_TEST_DATABASE_URL`.
#![cfg(feature = "tokio-postgres")]

use std::future::Future;
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    AllOf, AppDatabase, Attempt, AttemptStop, BatchSendOutcome, BoundedWaitAnswer, CallName,
    CancelScope, Client, CodecContext, CodecFailure, Config, Database, Decoded, Definitions,
    DurableFunction, DurableFunctionSpec, DurableRunRef, EncodedWorkflowRunRef, Execution,
    FeedPosition, FeedStart, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError, Once, PageCursor,
    PageRequest, PerennialDefect, PublishedValue, PublishedWaitAnswer, Queue, RefFact, RelayWake,
    RerunOutcome, Retention, Retry, RunFilter, RunForKeyAnswer, RunLimit, RunStop, RunningSteps,
    Schedule, SchedulePattern, SendOutcome, Signal, StartBy, StartOutcome, Task, TaskRunRef,
    TaskSpec, TestRuntime, TestSettings, ValueCodec, WhenFull, WorkflowContext,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);
/// The bound within which a client of these tests repairs a lost reply.
const TRY_FOR: Duration = Duration::from_millis(300);
const MINUTE: Duration = Duration::from_secs(60);
const FIRST: PublishedValue<String> = PublishedValue::new("first");
const SECOND: PublishedValue<String> = PublishedValue::new("second");
const GO: Signal<String, std::convert::Infallible> = Signal::new("go", 10);

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "live_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

const PER_TENANT: RunLimit = RunLimit::new("live_per_tenant", 10, WhenFull::Refuse);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ForTenant {
    tenant: String,
}

/// A task whose run limit is keyed by the member `tenant` of its input.
struct PerTenant;

#[perennial::task]
impl Task for PerTenant {
    const NAME: &'static str = "live_per_tenant_task";
    type Input = ForTenant;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
            .run_limit(PER_TENANT.per_key("tenant"))
    }
    async fn run(_attempt: Attempt, input: ForTenant) -> Result<String, AttemptStop<NoError>> {
        Ok(input.tenant)
    }
}

/// Publishes two values, waits for one signal and gives its payload.
struct Stages;

#[perennial::workflow]
impl DurableFunction for Stages {
    const NAME: &'static str = "live_stages";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(1))
            .publish(FIRST)
            .publish(SECOND)
            .signal(GO)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        ctx.publish(FIRST, format!("first:{input}")).await;
        ctx.publish(SECOND, format!("second:{input}")).await;
        match ctx.wait(GO.arrival(), DAY).await {
            BoundedWaitAnswer::Member(received) => Ok(received.payload),
            BoundedWaitAnswer::TimeReached(_) => Ok("no signal".to_owned()),
        }
    }
}

/// The next version of [`Stages`].
struct StagesNext;

#[perennial::workflow]
impl DurableFunction for StagesNext {
    const NAME: &'static str = "live_stages";
    const VERSION: u16 = 2;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(1))
            .publish(FIRST)
            .publish(SECOND)
            .signal(GO)
    }
    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(input)
    }
}

struct OneNode;

#[perennial::workflow]
impl Graph for OneNode {
    const NAME: &'static str = "live_one_node";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, "check".to_owned()).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: String) -> GraphEnd<String> {
        let node = g.task("node", Echo::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

/// A task whose body always panics, so each run of it fails.
struct Panics;

#[perennial::task]
impl Task for Panics {
    const NAME: &'static str = "live_panics";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_secs(1))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        panic!("the body of {input} panics")
    }
}

/// A graph whose end needs a node that always fails.
struct NodeFails;

#[perennial::workflow]
impl Graph for NodeFails {
    const NAME: &'static str = "live_node_fails";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, "check".to_owned()).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: String) -> GraphEnd<String> {
        let node = g.task("node", Panics::node_call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .task::<PerTenant>()
        .task::<Panics>()
        .durable_function::<Stages>()
        .durable_function::<StagesNext>()
        .graph::<OneNode>()
        .graph::<NodeFails>()
}

/// The debug text of the answer of `call`, or the text of the panic that ended it.
async fn answered<T>(call: impl Future<Output = T> + Send + 'static) -> Result<String, String>
where
    T: std::fmt::Debug + Send + 'static,
{
    match tokio::spawn(call).await {
        Ok(answer) => Ok(format!("{answer:?}")),
        Err(ended) => Err(match ended.into_panic().downcast::<PerennialDefect>() {
            Ok(defect) => format!("{defect}"),
            Err(_) => "a panic with no PerennialDefect".to_owned(),
        }),
    }
}

/// Fails unless the call answered a refusal that names the code `code`.
#[track_caller]
fn refused_with(answer: Result<String, String>, code: &str) {
    match answer {
        Ok(text) if text.contains(code) => {}
        Ok(text) => panic!("the answer does not name {code}: {text}"),
        Err(defect) => panic!("the call panicked in place of answering {code}: {defect}"),
    }
}

/// Fails unless the debug text of the answer starts with the outcome `outcome` and holds each of `names`.
#[track_caller]
fn answered_as(answer: Result<String, String>, outcome: &str, names: &[&str]) {
    match answer {
        Ok(text) if text.starts_with(outcome) && names.iter().all(|name| text.contains(name)) => {}
        Ok(text) => panic!("the answer is no {outcome} with {names:?}: {text}"),
        Err(defect) => panic!("the call panicked in place of answering {outcome}: {defect}"),
    }
}

/// Runs `body` on a test runtime over its own database.
async fn with_runtime<F>(definitions: Definitions, body: F)
where
    F: AsyncFnOnce(&TestRuntime, &TestDatabase),
{
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()).give_up_after(TRY_FOR),
        async |rt| {
            body(rt, &database).await;
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime ends");
}

/// A client of the runtime that a spawned task can own.
fn client_of(rt: &TestRuntime) -> Client {
    rt.app().with_give_up_after(TRY_FOR).expect("a whole bound")
}

async fn idle(rt: &TestRuntime) {
    rt.run_until_idle(500).await.expect("the runtime is idle");
}

async fn sent(client: &Client, text: &str) -> TaskRunRef<String, String, NoError> {
    match client.send(Echo::call(text.to_owned())).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the send: {other:?}"),
    }
}

async fn started(client: &Client, text: &str) -> DurableRunRef<String, String, NoError> {
    match client.start(Stages::call(text.to_owned())).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start: {other:?}"),
    }
}

/// A connection of the caller, with its driver task.
async fn caller_connection(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect");
    let _driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

// ---------------------------------------------------------------------------------------------------------------------
// The deadline of a call that is applied late
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_send_that_is_applied_after_its_deadline_answers_the_refusal_of_its_apply() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let now = rt.clock().now().await.expect("the time");
            let mut connection = caller_connection(database.url()).await;
            let mut transaction = connection.transaction().await.expect("begin");
            let held = {
                let mut caller = rt.app().transaction(&mut transaction);
                caller
                    .after_commit()
                    .send_keyed(
                        Echo::call("late".to_owned()).start_by(StartBy::FirstAttempt(now + MINUTE)),
                        Once::keep("late", DAY),
                    )
                    .await
                    .expect("the send is held")
            };
            transaction.commit().await.expect("commit");
            rt.clock()
                .advance(2 * MINUTE)
                .await
                .expect("the time moves");
            idle(rt).await;
            let client = client_of(rt);
            let answer = answered(async move { client.held_answer(&held.call).await }).await;
            refused_with(answer, "DeadlineNotAfterDueTime");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_repeat_of_a_send_is_final_once_the_first_call_can_no_longer_arrive() {
    // The text of a lost send; the second database never saw its commit.
    let text = std::sync::Mutex::new(String::new());
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let now = rt.clock().now().await.expect("the time");
            rt.lose_reply_until_give_up(CallName::Send);
            let lost = match rt
                .app()
                .send(Echo::call("lost".to_owned()).start_by(StartBy::FirstAttempt(now + MINUTE)))
                .await
            {
                SendOutcome::MaybeSent(lost) => lost,
                other => panic!("a lost reply: {other:?}"),
            };
            *text.lock().expect("the text") = lost.to_text();
        },
    )
    .await;
    let text = text.into_inner().expect("the text");
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            rt.clock()
                .advance(2 * MINUTE)
                .await
                .expect("the time moves");
            let lost = Echo::parse_lost_send(&text).expect("the text reads back");
            let client = client_of(rt);
            let early = answered(async move { client.repeat(lost).await }).await;
            let may_arrive = ["RepeatRefusedFirstMayArrive", "DeadlineNotAfterDueTime"];
            answered_as(early, "MaybeSent(", &may_arrive);
            // With the two minutes before it, more than the five minutes in which a send can still arrive.
            rt.clock()
                .advance(4 * MINUTE)
                .await
                .expect("the time moves");
            let lost = Echo::parse_lost_send(&text).expect("the text reads back");
            let client = client_of(rt);
            let last = answered(async move { client.repeat(lost).await }).await;
            answered_as(last, "NotSent(", &["DeadlineNotAfterDueTime"]);
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_repeat_of_a_batch_is_final_once_the_first_call_can_no_longer_arrive() {
    // The lost batch of the first database; the second one never saw its commit.
    let lost = std::sync::Mutex::new(None);
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let now = rt.clock().now().await.expect("the time");
            rt.lose_reply_until_give_up(CallName::SendBatch);
            let answer = rt
                .app()
                .send_batch(vec![
                    Echo::call("no deadline".to_owned()),
                    Echo::call("late".to_owned()).start_by(StartBy::FirstAttempt(now + MINUTE)),
                ])
                .await;
            match answer {
                BatchSendOutcome::MaybeBatchSent(maybe) => {
                    *lost.lock().expect("the batch") = Some(maybe);
                }
                other => panic!("a lost reply: {other:?}"),
            }
        },
    )
    .await;
    let lost = lost
        .into_inner()
        .expect("the batch")
        .expect("the reply of the batch is lost");
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            rt.clock()
                .advance(2 * MINUTE)
                .await
                .expect("the time moves");
            let (client, again) = (client_of(rt), lost.clone());
            let early = answered(async move { client.repeat(again).await }).await;
            let may_arrive = ["RepeatRefusedFirstMayArrive", "BatchItemRefused"];
            answered_as(early, "MaybeBatchSent(", &may_arrive);
            // With the two minutes before it, more than the five minutes in which a send can still arrive.
            rt.clock()
                .advance(4 * MINUTE)
                .await
                .expect("the time moves");
            let client = client_of(rt);
            let last = answered(async move { client.repeat(lost).await }).await;
            answered_as(
                last,
                "NotSent(",
                &["BatchItemRefused", "DeadlineNotAfterDueTime"],
            );
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// A keyed rerun in a caller transaction
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_rerun_in_a_caller_transaction_of_a_run_that_completed_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let run = sent(rt.app(), "x").await;
            idle(rt).await;
            let (client, url) = (client_of(rt), database.url().to_owned());
            let answer = answered(async move {
                let mut connection = caller_connection(&url).await;
                let mut transaction = connection.transaction().await.expect("begin");
                let mut caller = client.transaction(&mut transaction);
                caller
                    .after_commit()
                    .rerun_keyed(&run, Once::keep("again", DAY), "again")
                    .await
                    .map(|_| ())
            })
            .await;
            refused_with(answer, "RerunRefusedSourceCompleted");
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Tokens, cursors and positions
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_token_of_another_wait_is_refused_by_the_waits_after_a_token() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let run = started(rt.app(), "x").await;
            idle(rt).await;
            let of_first = match rt
                .app()
                .wait_published(&run, FIRST, Duration::ZERO)
                .await
                .expect("the first value")
            {
                PublishedWaitAnswer::Seen(seen) => seen.token,
                other => panic!("the first value is published: {other:?}"),
            };
            let client = client_of(rt);
            let (reading, token) = (run.clone(), of_first.clone());
            let answer = answered(async move {
                client
                    .wait_published_after(&reading, SECOND, &token, Duration::ZERO)
                    .await
            })
            .await;
            refused_with(answer, "TextOfAnotherDefinition");
            let client = client_of(rt);
            let answer = answered(async move {
                client
                    .wait_change_after(&run, &of_first, Duration::ZERO)
                    .await
            })
            .await;
            refused_with(answer, "TextOfAnotherKind");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_cursor_of_a_newer_format_is_refused_by_the_lists() {
    let newer: PageCursor =
        perennial_core::text_forms::PageCursorText(vec![2, 6, 0, 0, 0, 0, 0, 0, 0, 1])
            .to_text()
            .expect("the text of a cursor")
            .parse()
            .expect("a cursor");
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let run = started(rt.app(), "x").await;
            idle(rt).await;
            let (client, cursor) = (client_of(rt), newer.clone());
            let answer =
                answered(async move { client.steps(&run, PageRequest::after(cursor, 10)).await })
                    .await;
            refused_with(answer, "TextFromNewerFormat");
            let (client, cursor) = (client_of(rt), newer.clone());
            let answer = answered(async move {
                client
                    .ops()
                    .list_runs(
                        perennial::RunFilter::open_workflow_runs(),
                        PageRequest::after(cursor, 10),
                    )
                    .await
            })
            .await;
            refused_with(answer, "TextFromNewerFormat");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_position_past_the_end_of_its_group_is_refused_by_the_read() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let _registered = rt
                .app()
                .feed()
                .register("reader", FeedStart::Oldest, Duration::from_secs(3_600))
                .await;
            let _run = sent(rt.app(), "x").await;
            idle(rt).await;
            let current = rt
                .app()
                .feed()
                .current_position()
                .await
                .expect("the position of the feed");
            let group = perennial_core::text_forms::FeedPositionText::parse(&current.to_string())
                .expect("the text of a position")
                .group;
            let past: FeedPosition = perennial_core::text_forms::FeedPositionText {
                group,
                within: perennial_core::text_forms::FeedPositionWithin::Event { index: 900 },
            }
            .to_text()
            .expect("the text of a position")
            .parse()
            .expect("a position");
            let client = client_of(rt);
            let answer = answered(async move {
                client
                    .feed()
                    .acknowledge_and_read("reader", &past, Duration::from_millis(10))
                    .await
            })
            .await;
            refused_with(answer, "FeedPositionAheadOfReader");
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// A database that is not ready
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_in_a_caller_transaction_of_a_client_that_is_older_than_the_schema_answers() {
    with_runtime(
        definitions(),
        async |_rt: &TestRuntime, database: &TestDatabase| {
            // A deployment of the next version installed a schema that this client does not serve.
            let bookkeeping = caller_connection(database.url()).await;
            let newer = bookkeeping
                .execute(
                    "INSERT INTO perennial.perennial_migrations \
                     (version, description, installed_on, checksum, execution_time, \
                      min_compatible_version) \
                     SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) + 1 \
                     FROM perennial.perennial_migrations",
                    &[],
                )
                .await
                .expect("a newer schema version");
            assert_eq!(newer, 1);
            let client = Client::create(definitions(), Config::new(Database::new(database.url())))
                .expect("the client");
            let mut connection = caller_connection(database.url()).await;
            let answer = answered(async move {
                let mut transaction = connection.transaction().await.expect("begin");
                let mut caller = client.transaction(&mut transaction);
                let refused = caller
                    .now()
                    .send(Echo::call("x".to_owned()))
                    .await
                    .map(|_| ());
                drop(caller);
                refused
            })
            .await;
            let removed = bookkeeping
                .execute(
                    "DELETE FROM perennial.perennial_migrations WHERE description = 'later'",
                    &[],
                )
                .await
                .expect("the schema version is as before");
            assert_eq!(removed, 1);
            refused_with(answer, "DatabaseSchemaNewerThanClient");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_created_before_the_cluster_settings_are_registered_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            // A worker installs the schema and registers the settings in two steps; a client may call between them.
            let connection = caller_connection(database.url()).await;
            let removed = connection
                .execute("DELETE FROM perennial.perennial_cluster_settings", &[])
                .await
                .expect("the settings are removed");
            assert_eq!(removed, 1);
            let client = client_of(rt);
            let answer = answered(async move {
                client
                    .schedules()
                    .create(
                        Schedule::new(
                            "early",
                            Echo::call("x".to_owned()),
                            SchedulePattern::interval(DAY),
                            Tz::UTC,
                            1,
                        ),
                        "the first schedule",
                    )
                    .await
            })
            .await;
            refused_with(answer, "ClusterSettingsNotRegistered");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outbox_install_into_a_schema_that_does_not_exist_is_refused() {
    let app = TestDatabase::create().await;
    let orders = AppDatabase::new("orders", app.url(), RelayWake::Poll(Duration::from_secs(1)))
        .schema("not_there");
    with_runtime(
        definitions(),
        async |_rt: &TestRuntime, database: &TestDatabase| {
            let client = Client::create(
                definitions(),
                Config::new(Database::new(database.url())).app_database(orders),
            )
            .expect("the client");
            let answer = answered(async move { client.ops().install_outbox("orders").await }).await;
            refused_with(answer, "DatabaseSchemaMissing");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outbox_install_before_the_first_worker_installed_the_schema_is_refused() {
    let main = TestDatabase::create().await;
    let app = TestDatabase::create().await;
    let client = Client::create(
        definitions(),
        Config::new(Database::new(main.url())).app_database(AppDatabase::new(
            "orders",
            app.url(),
            RelayWake::Poll(Duration::from_secs(1)),
        )),
    )
    .expect("the client");
    let answer = answered(async move { client.ops().install_outbox("orders").await }).await;
    refused_with(answer, "DatabaseSchemaObjectMissing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fire_whose_stored_input_has_no_limit_key_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let pattern = SchedulePattern::hourly(0, 0);
            let created = rt
                .app()
                .schedules()
                .create(
                    Schedule::new(
                        "keyed",
                        PerTenant::call(ForTenant {
                            tenant: "acme".to_owned(),
                        }),
                        pattern.clone(),
                        Tz::UTC,
                        1,
                    ),
                    "keyed",
                )
                .await;
            assert!(
                matches!(
                    created,
                    perennial::ScheduleCreateOutcome::ScheduleCreated { .. }
                ),
                "{created:?}"
            );
            // The input as an older definition of the task stored it: with no member `tenant`.
            let stored = caller_connection(database.url())
                .await
                .execute(
                    "UPDATE perennial.perennial_schedule_definitions d SET input = '\\x007b7d'::bytea
                     FROM perennial.perennial_schedule_names n
                     WHERE n.schedule_name_id = d.schedule_name_id AND n.name = 'keyed'",
                    &[],
                )
                .await
                .expect("the older input is stored");
            assert_eq!(stored, 1, "the schedule has one definition");
            let now = rt.clock().now().await.expect("the time");
            let fire_time = pattern
                .fire_times(Tz::UTC, now - chrono::Duration::hours(1), now, 1)
                .expect("the fire times")[0];
            let client = client_of(rt);
            let answer =
                answered(
                    async move { client.schedules().fire("keyed", fire_time, "by hand").await },
                )
                .await;
            refused_with(answer, "InputRefused");
        },
    )
    .await;
}

/// A task that no worker registered, with the default retention.
struct ReaderNotRegistered;

#[perennial::task]
impl Task for ReaderNotRegistered {
    const NAME: &'static str = "live_not_registered";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_of_a_task_that_no_worker_registered_is_refused() {
    with_runtime(
        definitions(),
        async |_rt: &TestRuntime, database: &TestDatabase| {
            let client = Client::create(
                definitions().task::<ReaderNotRegistered>(),
                Config::new(Database::new(database.url())),
            )
            .expect("the client of the next build");
            let answer = answered(async move {
                client
                    .schedules()
                    .create(
                        Schedule::new(
                            "next",
                            ReaderNotRegistered::call("x".to_owned()),
                            SchedulePattern::interval(DAY),
                            Tz::UTC,
                            1,
                        ),
                        "a schedule of the next build",
                    )
                    .await
            })
            .await;
            refused_with(answer, "ScheduleTargetNotRegistered");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_of_a_client_whose_clock_is_far_behind_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let run = started(rt.app(), "x").await;
            // The records of commands up to this time are swept: the clock of the client is behind the sweep.
            let connection = caller_connection(database.url()).await;
            let moved = connection
                .execute(
                    "INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below) \
                     VALUES (2, now() + interval '1 day') \
                     ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
                    &[],
                )
                .await
                .expect("the sweep mark moves");
            assert_eq!(moved, 1);
            let client = client_of(rt);
            let paused = answered(async move { client.pause(&run, "stop").await }).await;
            let client = client_of(rt);
            let queue = answered(async move { client.queues().pause("default", "stop").await }).await;
            refused_with(paused, "ClientClockSkewTooLarge");
            refused_with(queue, "ClientClockSkewTooLarge");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_answer_of_a_call_of_an_app_database_that_the_client_does_not_declare_is_refused() {
    let app = TestDatabase::create().await;
    let orders = AppDatabase::new("orders", app.url(), RelayWake::Poll(Duration::from_secs(1)));
    let app_url = app.url().to_owned();
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let client = Client::create(
                definitions(),
                Config::new(Database::new(database.url())).app_database(orders),
            )
            .expect("the client");
            let installed = client.ops().install_outbox("orders").await;
            assert!(
                matches!(installed, perennial::OutboxInstallOutcome::OutboxInstalled),
                "{installed:?}"
            );
            let mut connection = caller_connection(&app_url).await;
            let mut transaction = connection.transaction().await.expect("begin");
            let held = {
                let mut caller = client.transaction_in(&mut transaction, "orders");
                caller
                    .after_commit()
                    .send(Echo::call("x".to_owned()))
                    .await
                    .expect("the send is held")
            };
            transaction.commit().await.expect("commit");
            let other = client_of(rt);
            let answer = answered(async move { other.held_answer(&held.call).await }).await;
            refused_with(answer, "AppDatabaseNotInConfig");
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Values that do not read
// ---------------------------------------------------------------------------------------------------------------------

/// A codec whose key exists, or whose key was destroyed.
struct KeyedCodec {
    key_destroyed: bool,
}

impl ValueCodec for KeyedCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        Ok(data.iter().map(|byte| byte ^ 0x5a).collect())
    }
    fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
        Ok(match self.key_destroyed {
            true => Decoded::KeyDestroyed,
            false => Decoded::Bytes(data.iter().map(|byte| byte ^ 0x5a).collect()),
        })
    }
}

fn client_with_codec(url: &str, key_destroyed: bool) -> Client {
    Client::create(
        definitions(),
        Config::new(Database::new(url)).value_codec(KeyedCodec { key_destroyed }),
    )
    .expect("a client with a codec")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_run_whose_input_was_erased_answers_that_the_value_is_unreadable() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let writer = client_with_codec(database.url(), false);
            let source = sent(&writer, "secret").await;
            let cancelled = rt
                .app()
                .cancel(&source, CancelScope::StopIfRunning, "not needed")
                .await;
            assert!(
                matches!(cancelled, perennial::CommandOutcome::Applied { .. }),
                "{cancelled:?}"
            );
            writer.close().await;
            let reader = client_with_codec(database.url(), true);
            let answer = answered(async move { reader.rerun(&source, "again").await }).await;
            refused_with(answer, "RunValueUnreadable");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_workflow_run_whose_key_a_codec_encoded_starts() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            let writer = client_with_codec(database.url(), false);
            let key = Once::keep("order-1", DAY);
            let source = match writer
                .start_keyed(Stages::call("secret".to_owned()), key)
                .await
            {
                perennial::KeyedStartOutcome::Started(started) => started.run,
                other => panic!("the start: {other:?}"),
            };
            let cancelled = writer
                .cancel(&source, RunningSteps::StopRunningSteps, "not needed")
                .await;
            assert!(
                matches!(cancelled, perennial::CommandOutcome::Applied { .. }),
                "{cancelled:?}"
            );
            idle(rt).await;
            let state = format!("{:?}", writer.state(&source).await);
            assert!(state.contains("Cancelled"), "{state}");
            let answer = answered(async move { writer.rerun(&source, "again").await }).await;
            assert!(
                matches!(&answer, Ok(text) if text.starts_with("Rerun(")),
                "{answer:?}"
            );
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_with_no_codec_reads_which_workflow_a_run_is_a_run_of() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, database: &TestDatabase| {
            // The codec encodes the text of the key, which the state of the run holds.
            let writer = client_with_codec(database.url(), false);
            let keyed = writer
                .start_keyed(Stages::call("x".to_owned()), Once::keep("secret", DAY))
                .await;
            let run = match keyed {
                perennial::KeyedStartOutcome::Started(started) => started.run,
                other => panic!("the start: {other:?}"),
            };
            writer.close().await;
            let client = client_of(rt);
            let id = run.id().clone();
            let answer = answered(async move {
                client.workflow_run(&id).await.map(|found| match found {
                    EncodedWorkflowRunRef::DurableFunction(run) => {
                        run.workflow_name().known().map(str::to_owned)
                    }
                    EncodedWorkflowRunRef::Graph(run) => {
                        run.workflow_name().known().map(str::to_owned)
                    }
                })
            })
            .await;
            assert_eq!(answer.as_deref(), Ok("Ok(Some(\"live_stages\"))"));
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Refs
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_by_a_durable_ref_for_a_graph_whose_end_join_did_not_hold_names_the_graph() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let started = match rt.app().start(NodeFails::call("x".to_owned())).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start: {other:?}"),
            };
            idle(rt).await;
            let through_its_own_ref = rt.app().wait(&started, Duration::ZERO).await;
            assert!(
                format!("{through_its_own_ref:?}").contains("EndJoinNotMet"),
                "{through_its_own_ref:?}"
            );
            let client = client_of(rt);
            let as_durable = DurableRunRef::of_id(started.id().clone());
            let answer = answered(async move {
                client
                    .wait(&as_durable, Duration::ZERO)
                    .await
                    .map(|_| ())
                    .map_err(|ended| format!("{ended:?}"))
            })
            .await;
            refused_with(answer.clone(), "RunOfAnotherDefinition");
            refused_with(answer, "live_node_fails");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_ref_of_the_run_of_a_key_names_the_version_of_that_run() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let outcome = rt
                .app()
                .start_keyed(Stages::call("x".to_owned()), Once::keep("k", DAY))
                .await;
            assert!(
                matches!(outcome, perennial::KeyedStartOutcome::Started(_)),
                "{outcome:?}"
            );
            let found = match rt
                .app()
                .run_for_key(StagesNext::definition(), "k")
                .await
                .expect("the run of the key")
            {
                RunForKeyAnswer::Found(perennial::KeyedRun::Open(open)) => open.run,
                other => panic!("the run is open: {other:?}"),
            };
            assert_eq!(found.workflow_version(), RefFact::Known(1));
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_text_of_a_lost_rerun_through_an_id_only_ref_reads_back() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let source = sent(rt.app(), "x").await;
            let _cancelled = rt
                .app()
                .cancel(&source, CancelScope::StopIfRunning, "not needed")
                .await;
            rt.lose_reply_until_give_up(CallName::Rerun);
            let lost = match rt
                .app()
                .rerun(&TaskRunRef::of_id(source.id().clone()), "again")
                .await
            {
                RerunOutcome::MaybeRerun(lost) => lost,
                other => panic!("a lost rerun: {other:?}"),
            };
            let read = lost.to_text().parse::<perennial::LostCall>();
            assert!(read.is_ok(), "{read:?}");
        },
    )
    .await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Texts and times
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_name_above_its_bound_in_a_send_option_is_a_queue_that_no_deployment_registered() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let name: &'static str = Box::leak("q".repeat(10_000).into_boxed_str());
            let call = || Echo::call("x".to_owned()).queue(Queue::new(name, 1));
            let (client, item) = (client_of(rt), call());
            let answer = answered(async move { client.send(item).await }).await;
            refused_with(answer, "QueueNotRegistered");
            let (client, item) = (client_of(rt), call());
            let answer = answered(async move { client.send_batch(vec![item]).await }).await;
            refused_with(answer, "QueueNotRegistered");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_with_a_nul_character_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let client = client_of(rt);
            let keyed = answered(async move {
                client
                    .send_keyed(Echo::call("x".to_owned()), Once::keep("a\0b", DAY))
                    .await
            })
            .await;
            let run = started(rt.app(), "x").await;
            let client = client_of(rt);
            let paused = answered(async move { client.pause(&run, "a\0b").await }).await;
            let client = client_of(rt);
            let queued = answered(async move {
                client
                    .send(Echo::call("x".to_owned()).queue(Queue::new("a\0b", 1)))
                    .await
            })
            .await;
            for answer in [keyed, paused, queued] {
                refused_with(answer, "TextHasNul");
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_time_that_the_wire_does_not_hold_is_refused() {
    with_runtime(
        definitions(),
        async |rt: &TestRuntime, _database: &TestDatabase| {
            let pattern = SchedulePattern::hourly(0, 0);
            let created = rt
                .app()
                .schedules()
                .create(
                    Schedule::new(
                        "hourly",
                        Echo::call("x".to_owned()),
                        pattern.clone(),
                        Tz::UTC,
                        1,
                    ),
                    "hourly",
                )
                .await;
            assert!(
                matches!(
                    created,
                    perennial::ScheduleCreateOutcome::ScheduleCreated { .. }
                ),
                "{created:?}"
            );
            let now = rt.clock().now().await.expect("the time");
            let fire_time = pattern
                .fire_times(Tz::UTC, now - chrono::Duration::hours(1), now, 1)
                .expect("the fire times")[0];
            let client = client_of(rt);
            let answer = answered(async move {
                client
                    .schedules()
                    .fire(
                        "hourly",
                        fire_time + chrono::Duration::nanoseconds(1),
                        "by hand",
                    )
                    .await
            })
            .await;
            refused_with(answer, "TimeNotWholeMicroseconds");
            let late = chrono::DateTime::<chrono::Utc>::MAX_UTC;
            for (time, code) in [
                (
                    now + chrono::Duration::nanoseconds(1),
                    "TimeNotWholeMicroseconds",
                ),
                (
                    late - chrono::Duration::nanoseconds(999),
                    "DueTimeOverMaximum",
                ),
            ] {
                let client = client_of(rt);
                let listed = answered(async move {
                    client
                        .ops()
                        .list_runs(
                            RunFilter::open_task_runs().before(time),
                            PageRequest::first(10),
                        )
                        .await
                })
                .await;
                refused_with(listed, code);
                let client = client_of(rt);
                let fires = answered(async move {
                    client
                        .schedules()
                        .fires("hourly", Some(time), None, PageRequest::first(10))
                        .await
                })
                .await;
                refused_with(fires, code);
            }
        },
    )
    .await;
}
