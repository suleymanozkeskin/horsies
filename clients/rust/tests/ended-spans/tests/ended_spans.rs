//! A worker with an OTLP trace endpoint makes one span for each attempt: an isolated task that the worker killed at its
//! timeout, the attempts that a child ended (completed, failed, passed the deadline), and the nodes of a graph, alone or
//! under a durable function. The collector reads the spans by hand. The Rust client carries no trace on a send, so
//! these spans have no parent.

use std::collections::BTreeMap;
use std::error::Error;
use std::path::Path;
use std::time::{Duration, Instant};

use horsies::{
    Client, Config, Database, DurableFunction, Graph, SendOutcome, StartOutcome, Task, TaskRunRef,
    WaitAnswer, WaitError, WorkflowRunId,
};
use horsies_core::text_forms::WorkflowRunIdText;
use horsies_ended_spans_tests::otlp::{Collector, SpanFacts};
use horsies_ended_spans_tests::{
    CHAIN_NODE_TASKS, GraphUnderDurable, HoldUntilTimeout, IsolatedRejects, IsolatedValue,
    SharedHolds, SharedValue, SpanChain, definitions,
};
use horsies_program_test_support::live::LiveApp;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const WORKER_BINARY: &str = env!("CARGO_BIN_EXE_span-worker");
const RUN_WAIT: Duration = Duration::from_secs(30);
const SPAN_WAIT: Duration = Duration::from_secs(20);
const SPAN_POLL: Duration = Duration::from_millis(200);
/// How long a second span for the same attempt would need to come after the first.
const LATE_SPAN_WAIT: Duration = Duration::from_secs(3);

async fn live_app(collector: &Collector, label: &str) -> TestResult<LiveApp> {
    let live = LiveApp::start(
        Path::new(WORKER_BINARY),
        &[("OTLP_TRACE_ENDPOINT", collector.endpoint.as_str())],
        label,
        |url| Client::create(definitions(), Config::new(Database::new(url))),
    )
    .await?;
    Ok(live)
}

/// The spans of each task name, once every name has one and a late second span of an attempt had time to arrive.
async fn spans_of_each(
    collector: &Collector,
    task_names: &[&str],
) -> TestResult<BTreeMap<String, Vec<SpanFacts>>> {
    let deadline = Instant::now() + SPAN_WAIT;
    loop {
        let spans = collector.spans()?;
        let missing: Vec<&str> = task_names
            .iter()
            .copied()
            .filter(|name| {
                !spans
                    .iter()
                    .any(|span| span.text("horsies.task.name") == Some(*name))
            })
            .collect();
        if missing.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "no span for {missing:?}: {} POST bodies, spans={spans:?}",
                collector.body_count()
            )
            .into());
        }
        tokio::time::sleep(SPAN_POLL).await;
    }
    tokio::time::sleep(LATE_SPAN_WAIT).await;
    let spans = collector.spans()?;
    Ok(task_names
        .iter()
        .map(|name| {
            let named = spans
                .iter()
                .filter(|span| span.text("horsies.task.name") == Some(*name))
                .cloned()
                .collect();
            ((*name).to_owned(), named)
        })
        .collect())
}

fn only_span<'a>(
    spans: &'a BTreeMap<String, Vec<SpanFacts>>,
    task_name: &str,
) -> TestResult<&'a SpanFacts> {
    match spans.get(task_name).map(Vec::as_slice) {
        Some([span]) => Ok(span),
        other => Err(format!(
            "{task_name} has {} spans: {other:?}",
            other.map_or(0, <[SpanFacts]>::len)
        )
        .into()),
    }
}

async fn send<T: Task>(
    live: &LiveApp,
    input: T::Input,
) -> TestResult<TaskRunRef<T::Input, T::Output, T::Error>> {
    match live.app.send(T::call(input)).await {
        SendOutcome::Sent(sent) => Ok(sent.run),
        SendOutcome::NotSent(reason) => Err(reason.into()),
        SendOutcome::MaybeSent(maybe) => {
            Err(format!("the send is not confirmed: {}", maybe.reason).into())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_an_endpoint_sends_a_span_for_an_attempt_it_ended() -> TestResult {
    let collector = Collector::start()?;
    let live = live_app(&collector, "ended_spans").await?;

    let run = send::<HoldUntilTimeout>(&live, ()).await?;
    match live.app.wait(&run, RUN_WAIT).await {
        Err(WaitError::NotCompleted(failure)) => assert!(
            failure.reason.to_string().starts_with("TASK_TIMEOUT"),
            "{}",
            failure.reason
        ),
        other => return Err(format!("the run did not end at its timeout: {other:?}").into()),
    }

    let spans = spans_of_each(&collector, &[HoldUntilTimeout::NAME]).await?;
    let span = only_span(&spans, HoldUntilTimeout::NAME)?;
    assert_eq!(
        span.name,
        format!("horsies.task.{}", HoldUntilTimeout::NAME)
    );
    assert_eq!(span.text("error.type"), Some("TASK_TIMEOUT"));
    assert_eq!(span.text("horsies.execution"), Some("ISOLATED"));
    assert_eq!(span.status_code, 2);
    live.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_attempt_that_its_child_ended_has_one_span_with_how_it_ended() -> TestResult {
    let collector = Collector::start()?;
    let live = live_app(&collector, "child_spans").await?;

    let isolated = send::<IsolatedValue>(&live, 7).await?;
    let shared = send::<SharedValue>(&live, 8).await?;
    let rejected = send::<IsolatedRejects>(&live, 9).await?;
    let holds = send::<SharedHolds>(&live, 10).await?;

    assert!(matches!(
        live.app.wait(&isolated, RUN_WAIT).await,
        Ok(WaitAnswer::Completed(7))
    ));
    assert!(matches!(
        live.app.wait(&shared, RUN_WAIT).await,
        Ok(WaitAnswer::Completed(8))
    ));
    assert!(matches!(
        live.app.wait(&rejected, RUN_WAIT).await,
        Err(WaitError::Failed(_))
    ));
    match live.app.wait(&holds, RUN_WAIT).await {
        Err(WaitError::NotCompleted(failure)) => assert!(
            failure.reason.to_string().starts_with("TASK_TIMEOUT"),
            "{}",
            failure.reason
        ),
        other => {
            return Err(format!("the shared run did not end at its timeout: {other:?}").into());
        }
    }

    let names = [
        IsolatedValue::NAME,
        SharedValue::NAME,
        IsolatedRejects::NAME,
        SharedHolds::NAME,
    ];
    let spans = spans_of_each(&collector, &names).await?;

    let completed_isolated = only_span(&spans, IsolatedValue::NAME)?;
    assert_eq!(
        completed_isolated.text("horsies.execution"),
        Some("ISOLATED")
    );
    assert_eq!(
        completed_isolated.text("horsies.attempt.end"),
        Some("returned")
    );
    assert_eq!(completed_isolated.number("horsies.attempt"), Some(1));
    assert_eq!(completed_isolated.text("error.type"), None);
    assert_eq!(completed_isolated.status_code, 0);

    let completed_shared = only_span(&spans, SharedValue::NAME)?;
    assert_eq!(
        completed_shared.text("horsies.execution"),
        Some("SHARED_ASYNC")
    );
    assert_eq!(
        completed_shared.text("horsies.attempt.end"),
        Some("returned")
    );
    assert_eq!(completed_shared.text("error.type"), None);
    assert_eq!(completed_shared.status_code, 0);

    let failed = only_span(&spans, IsolatedRejects::NAME)?;
    assert_eq!(failed.text("horsies.attempt.end"), Some("failed"));
    assert_eq!(failed.text("error.type"), Some("SPAN_REJECTED"));
    assert_eq!(failed.status_code, 2);

    let timed_out = only_span(&spans, SharedHolds::NAME)?;
    assert_eq!(timed_out.text("horsies.execution"), Some("SHARED_ASYNC"));
    assert_eq!(timed_out.text("horsies.attempt.end"), Some("timed_out"));
    assert_eq!(timed_out.text("error.type"), Some("TASK_TIMEOUT"));
    assert_eq!(timed_out.status_code, 2);
    for span in spans.values().flatten() {
        assert_eq!(span.text("horsies.workflow.id"), None, "{span:?}");
    }
    live.stop().await?;
    Ok(())
}

/// One span per node, in the two modes; each names the graph run, its own node and the root run. Returns the graph run
/// that the nodes name.
/// The UUID of a workflow run, as the span attributes write it.
fn workflow_uuid_of(run: &WorkflowRunId) -> String {
    match WorkflowRunIdText::parse(&run.to_string()) {
        Ok(text_form) => text_form.0.to_string(),
        Err(error) => panic!("the id text of a run did not parse: {error}"),
    }
}

fn assert_chain_spans_name_their_nodes(
    spans: &BTreeMap<String, Vec<SpanFacts>>,
    expected_graph: Option<&str>,
    expected_root: &str,
) -> TestResult<String> {
    let mut nodes: Vec<&SpanFacts> = spans.values().flatten().collect();
    assert_eq!(nodes.len(), CHAIN_NODE_TASKS.len(), "{nodes:?}");
    nodes.sort_by_key(|span| span.number("horsies.workflow.node_index"));
    let indexes: Vec<Option<u64>> = nodes
        .iter()
        .map(|span| span.number("horsies.workflow.node_index"))
        .collect();
    assert!(indexes.iter().all(Option::is_some), "{indexes:?}");
    assert!(
        indexes.windows(2).all(|pair| pair[0] < pair[1]),
        "the nodes share an index: {indexes:?}"
    );
    let task_names: Vec<Option<&str>> = nodes
        .iter()
        .map(|span| span.text("horsies.task.name"))
        .collect();
    assert_eq!(
        task_names,
        CHAIN_NODE_TASKS
            .iter()
            .copied()
            .map(Some)
            .collect::<Vec<_>>()
    );
    let graph = nodes[0]
        .text("horsies.workflow.id")
        .ok_or("a node span names no graph run")?
        .to_owned();
    for span in &nodes {
        assert_eq!(span.text("horsies.workflow.id"), Some(graph.as_str()));
        assert_eq!(span.text("horsies.workflow.root_id"), Some(expected_root));
        assert_eq!(span.text("horsies.attempt.end"), Some("returned"));
    }
    if let Some(expected) = expected_graph {
        assert_eq!(graph, expected);
    }
    Ok(graph)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_node_of_a_graph_names_its_graph_run_its_node_and_the_root_run() -> TestResult {
    let collector = Collector::start()?;
    let live = live_app(&collector, "graph_spans").await?;
    let started = match live.app.start(SpanChain::call(1)).await {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    let WaitAnswer::Completed(output) = live.app.wait(&started, RUN_WAIT).await? else {
        return Err("the graph is still open".into());
    };
    assert_eq!(output, 1);

    let run_id = workflow_uuid_of(started.id());
    let spans = spans_of_each(&collector, &[SharedValue::NAME, IsolatedValue::NAME]).await?;
    let _graph = assert_chain_spans_name_their_nodes(&spans, Some(&run_id), &run_id)?;
    live.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_node_of_a_graph_that_a_durable_function_ran_as_a_child_names_the_graph_run_and_the_root_run()
-> TestResult {
    let collector = Collector::start()?;
    let live = live_app(&collector, "graph_child_spans").await?;
    let started = match live.app.start(GraphUnderDurable::call(1)).await {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    let WaitAnswer::Completed(output) = live.app.wait(&started, RUN_WAIT).await? else {
        return Err("the durable function is still open".into());
    };
    assert_eq!(output, 1, "the child graph did not complete");

    let root_id = workflow_uuid_of(started.id());
    let spans = spans_of_each(&collector, &[SharedValue::NAME, IsolatedValue::NAME]).await?;
    let graph = assert_chain_spans_name_their_nodes(&spans, None, &root_id)?;
    assert_ne!(
        graph, root_id,
        "the child graph is its own run: its nodes name it, and the durable run as the root"
    );
    live.stop().await?;
    Ok(())
}
