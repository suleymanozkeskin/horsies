//! A wrong argument of a public call is a refusal that the call answers, never a panic of the caller.
//!
//! Each refusal here comes before the first statement, so the client of these tests names a server that does not
//! exist, and no test needs a database.

use std::future::Future;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use horsies::{
    AllOf, Attempt, AttemptStop, CallerConnection, CallerStatementError, Client, Config, Database,
    Definitions, DurableFunction, DurableFunctionSpec, Execution, FeedPosition, FeedStart, Graph,
    GraphBuilder, GraphEnd, GraphSpec, HorsiesDefect, NoError, Once, OutputPosition, Retention,
    Retry, RunStop, Signal, Task, TaskRunId, TaskSpec, WorkflowContext, WorkflowRunId,
};
use opentelemetry::Context;
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{
    FutureExt, SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
};

const NUDGE: Signal<String, std::convert::Infallible> = Signal::new("nudge", 10);
const NO_SERVER: &str = "postgres://postgres@127.0.0.1:1/none";
const DAY: Duration = Duration::from_secs(86_400);

struct Echo;

#[horsies::task]
impl Task for Echo {
    const NAME: &'static str = "argument_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct Nudged;

#[horsies::workflow]
impl DurableFunction for Nudged {
    const NAME: &'static str = "argument_nudged";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, DAY)
            .retention(Retention::days(1))
            .signal(NUDGE)
    }
    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(input)
    }
}

struct OneNode;

#[horsies::workflow]
impl Graph for OneNode {
    const NAME: &'static str = "argument_one_node";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, DAY, "check".to_owned()).retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: String) -> GraphEnd<String> {
        let node = g.task("node", Echo::call(input));
        g.end(&node, AllOf::new().completed(&node))
    }
}

fn client() -> Client {
    Client::create(
        Definitions::new()
            .task::<Echo>()
            .durable_function::<Nudged>()
            .graph::<OneNode>(),
        Config::new(Database::new(NO_SERVER)),
    )
    .expect("a client that never connects")
    .with_give_up_after(Duration::ZERO)
}

/// The debug text of the answer of `call`, or the text of the panic that ended it.
async fn answered<T>(call: impl Future<Output = T> + Send + 'static) -> Result<String, String>
where
    T: std::fmt::Debug + Send + 'static,
{
    match tokio::spawn(call).await {
        Ok(answer) => Ok(format!("{answer:?}")),
        Err(ended) => Err(match ended.into_panic().downcast::<HorsiesDefect>() {
            Ok(defect) => format!("{defect}"),
            Err(_) => "a panic with no HorsiesDefect".to_owned(),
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

const RUN: uuid::Uuid = uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001);

fn task_run() -> TaskRunId {
    horsies_core::text_forms::TaskRunIdText(RUN)
        .to_text()
        .expect("the text of a task run id")
        .parse()
        .expect("a task run id")
}

fn workflow_run() -> WorkflowRunId {
    horsies_core::text_forms::WorkflowRunIdText(RUN)
        .to_text()
        .expect("the text of a workflow run id")
        .parse()
        .expect("a workflow run id")
}

fn feed_position() -> FeedPosition {
    horsies_core::text_forms::FeedPositionText::end_of_group(0)
        .to_text()
        .expect("the text of a feed position")
        .parse()
        .expect("a feed position")
}

/// A driver connection that runs one statement only: the one that fails on purpose. A refused call puts the transaction
/// of the caller in the aborted state with it, so that no commit stores the row without the run.
struct NoConnection;

impl NoConnection {
    /// The answer of the server to the statement that fails on purpose. Every other statement is a defect of the call.
    fn division_by_zero(statement: &str) -> CallerStatementError {
        assert_eq!(
            statement, "SELECT 1 / 0 AS result",
            "a refused call ran another statement"
        );
        CallerStatementError {
            sqlstate: "22012".to_owned(),
            message: "division by zero".to_owned(),
        }
    }
}

impl CallerConnection for NoConnection {
    async fn execute(
        &mut self,
        statement: &str,
        _params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        Err(NoConnection::division_by_zero(statement))
    }
    async fn query(
        &mut self,
        statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Err(NoConnection::division_by_zero(statement))
    }
}

/// Expected failure: the reasons of the call do not list this refusal, so the client raises a defect.
#[tokio::test]
#[should_panic(expected = "Step: the core answered COUNT_OUT_OF_RANGE")]
async fn a_step_number_outside_its_range_is_refused_by_the_step_read() {
    for number in [0_u32, 3_000_000_000] {
        let client = client();
        let answer = answered(async move {
            client
                .step(&Nudged::ref_of(workflow_run()), number, Echo::definition())
                .await
        })
        .await;
        refused_with(answer, "CountOutOfRange");
    }
}

/// Expected failure: the reasons of the call do not list this refusal, so the client raises a defect.
#[tokio::test]
#[should_panic(expected = "EndHooks: the core answered COUNT_OUT_OF_RANGE")]
async fn a_step_number_outside_its_range_is_refused_by_the_read_of_its_end_hooks() {
    let client = client();
    let answer = answered(async move {
        client
            .step_end_hooks(&Nudged::ref_of(workflow_run()), 0_u32)
            .await
    })
    .await;
    refused_with(answer, "CountOutOfRange");
}

/// Expected failure: the reasons of the call do not list this refusal, so the client raises a defect.
#[tokio::test]
#[should_panic(expected = "Step: the core answered TEXT_SIZE_OUT_OF_RANGE")]
async fn a_node_id_above_its_bound_is_refused_by_the_step_read() {
    let client = client();
    let answer = answered(async move {
        client
            .step(
                &OneNode::ref_of(workflow_run()),
                "n".repeat(10_000),
                Echo::definition(),
            )
            .await
    })
    .await;
    refused_with(answer, "TextSizeOutOfRange");
}

/// Expected failure: the reasons of the call do not list this refusal, so the client raises a defect.
#[tokio::test]
#[should_panic(expected = "WaitOutput: the core answered COUNT_OUT_OF_RANGE")]
async fn an_output_position_outside_its_range_is_refused_by_the_output_wait() {
    let positions = [
        OutputPosition {
            attempt: 0,
            number: 0,
        },
        OutputPosition {
            attempt: 40_000,
            number: 0,
        },
        OutputPosition {
            attempt: 1,
            number: 3_000_000_000,
        },
    ];
    for position in positions {
        let client = client();
        let answer = answered(async move {
            client
                .wait_output(&Echo::ref_of(task_run()), Some(position), Duration::ZERO)
                .await
        })
        .await;
        refused_with(answer, "CountOutOfRange");
    }
}

#[tokio::test]
async fn a_feed_reader_name_that_is_no_name_is_refused_by_the_register() {
    for name in [String::new(), "r".repeat(10_000)] {
        let client = client();
        let answer = answered(async move {
            client
                .feed()
                .register(&name, FeedStart::Now, Duration::from_secs(3_600))
                .await
        })
        .await;
        refused_with(answer, "NameInvalid");
    }
}

#[tokio::test]
async fn a_feed_reader_name_that_is_no_name_is_refused_by_the_unregister_and_the_read() {
    let unregistering = client();
    let answer = answered(async move { unregistering.feed().unregister("").await }).await;
    refused_with(answer, "NameInvalid");
    let reading = client();
    let answer = answered(async move {
        reading
            .feed()
            .read("", &feed_position(), Duration::from_secs(1))
            .await
    })
    .await;
    refused_with(answer, "NameInvalid");
}

/// Expected failure: the reasons of the call do not list this refusal, so the client raises a defect.
#[tokio::test]
#[should_panic(expected = "SignalOrStart: the core answered TIME_NOT_WHOLE_MICROSECONDS")]
async fn a_delay_with_nanoseconds_is_refused_by_signal_or_start() {
    let client = client();
    let begins = Utc
        .timestamp_opt(1_900_000_000, 123_456_789)
        .single()
        .expect("a time");
    let answer = answered(async move {
        client
            .signal_or_start(
                Nudged::call("x".to_owned()).delay(begins),
                Once::keep("k", DAY),
                NUDGE.with("n".to_owned()).dedup_key("d"),
            )
            .await
    })
    .await;
    refused_with(answer, "TimeNotWholeMicroseconds");
}

#[tokio::test]
async fn an_empty_batch_of_starts_in_a_caller_transaction_is_refused_as_an_empty_batch() {
    let starting = client();
    let answer = answered(async move {
        let mut connection = NoConnection;
        let mut transaction = starting.transaction(&mut connection);
        transaction
            .start_batch(Vec::<horsies::DurableFunctionCall<String, String, NoError>>::new())
            .await
            .map(|_| ())
    })
    .await;
    refused_with(answer, "BatchEmpty");
    let keyed = client();
    let answer = answered(async move {
        let mut connection = NoConnection;
        let mut transaction = keyed.transaction(&mut connection);
        transaction
            .start_batch_keyed(Vec::<(
                horsies::DurableFunctionCall<String, String, NoError>,
                Once,
            )>::new())
            .await
            .map(|_| ())
    })
    .await;
    refused_with(answer, "BatchEmpty");
}

#[tokio::test]
async fn an_empty_batch_of_starts_in_an_outbox_transaction_is_refused_as_an_empty_batch() {
    let client = Client::create(
        Definitions::new()
            .task::<Echo>()
            .durable_function::<Nudged>(),
        Config::new(Database::new(NO_SERVER)).app_database(horsies::AppDatabase::new(
            "orders",
            "postgres://postgres@127.0.0.1:1/orders",
            horsies::RelayWake::Poll(Duration::from_secs(1)),
        )),
    )
    .expect("a client that never connects");
    let answer = answered(async move {
        let mut connection = NoConnection;
        let mut transaction = client.transaction_in(&mut connection, "orders");
        transaction
            .start_batch(Vec::<horsies::DurableFunctionCall<String, String, NoError>>::new())
            .await
            .map(|_| ())
    })
    .await;
    refused_with(answer, "BatchEmpty");
}

/// A propagator that writes a W3C baggage header of 5,000 bytes; the header may hold 8,192.
#[derive(Debug)]
struct LongBaggage;

static NO_FIELDS: [String; 0] = [];

impl TextMapPropagator for LongBaggage {
    fn inject_context(&self, context: &Context, injector: &mut dyn Injector) {
        let span = context.span().span_context().clone();
        injector.set(
            "traceparent",
            format!("00-{}-{}-01", span.trace_id(), span.span_id()),
        );
        injector.set("baggage", format!("tenant={}", "t".repeat(5_000)));
    }
    fn extract_with_context(&self, context: &Context, _extractor: &dyn Extractor) -> Context {
        context.clone()
    }
    fn fields(&self) -> FieldIter<'_> {
        FieldIter::new(&NO_FIELDS)
    }
}

/// Expected failure: a trace carrier above its bound refuses the send, and the reasons of the call do not list it.
#[tokio::test]
#[should_panic(expected = "Send: the core answered TEXT_SIZE_OUT_OF_RANGE")]
async fn a_send_inside_a_span_with_a_long_baggage_answers() {
    opentelemetry::global::set_text_map_propagator(LongBaggage);
    let span = SpanContext::new(
        TraceId::from(7_u128),
        SpanId::from(9_u64),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    let client = client();
    let answer = answered(
        async move { client.send(Echo::call("x".to_owned())).await }
            .with_context(Context::new().with_remote_span_context(span)),
    )
    .await;
    refused_with(answer, "NotSent");
}
