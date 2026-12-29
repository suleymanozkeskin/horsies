//! Scenario OBS-03: the CMP-01 programme exports its attempt spans to a local collector, with no payload attribute,
//! and the collected spans form one trace tree of run, wake-up and step spans with child runs under their parent
//! step (the trace hierarchy of the core).
//!
//! The start runs under a caller active span and carries its trace id.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::{Context as OtelContext, global};
use perennial::{
    Client, RunEndKind, RunId, SignalOutcome, StartOutcome, StepFacts, StepKind, WakeUpEndCode,
    WorkflowRef, WorkflowRunEvent,
};
use perennial_e2e::harness::{
    Scenario, WorkerExit, producer, serving_worker_id, wait_for_workers, wait_until,
    when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress, completed_text};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix_helpers::wait_step_run_id;
use perennial_e2e::obs_ver_helpers::{
    AttributeValue, CollectedSpan, Collector, check_fresh_app_reads, start_collector,
};
use perennial_e2e::programs::fulfilment::{
    self, Approved, Batch, BatchReport, FulfilOrderRef, Order, PACK_FAILED, PACK_GATE, Prices,
    UNIT_PRICE_CENTS, order_input,
};
use perennial_e2e::programs::observed_fulfilment::{self, OTLP_ENDPOINT_VARIABLE};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const APPROVER: &str = "obs03approver7f3a";
const APPROVED_ORDERS: [&str; 2] = ["obs03order1", "obs03order2"];
const CALLER_TRACE_ID_TEXT: &str = "0af7651916cd43dd8448eb211c80319c";
const CALLER_TRACE_ID: u128 = 0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c;
const CALLER_SPAN_ID: u64 = 0xb7ad_6b71_6920_3331;
const CALLER_SPAN_ID_TEXT: &str = "b7ad6b7169203331";

#[derive(Debug)]
struct TestPropagator;

static FIELDS: [String; 0] = [];

impl TextMapPropagator for TestPropagator {
    fn inject_context(&self, cx: &OtelContext, injector: &mut dyn Injector) {
        let span = cx.span().span_context().clone();
        injector.set(
            "traceparent",
            format!("00-{}-{}-01", span.trace_id(), span.span_id()),
        );
    }

    fn extract_with_context(&self, cx: &OtelContext, _extractor: &dyn Extractor) -> OtelContext {
        cx.clone()
    }

    fn fields(&self) -> FieldIter<'_> {
        FieldIter::new(&FIELDS)
    }
}

fn caller_span() -> OtelContext {
    let span_context = SpanContext::new(
        TraceId::from(CALLER_TRACE_ID),
        SpanId::from(CALLER_SPAN_ID),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    OtelContext::new().with_remote_span_context(span_context)
}

struct InCallerSpan<F> {
    context: OtelContext,
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for InCallerSpan<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _current = this.context.clone().attach();
        this.inner.as_mut().poll(cx)
    }
}

fn in_caller_span<F: Future>(context: OtelContext, inner: F) -> InCallerSpan<F> {
    InCallerSpan {
        context,
        inner: Box::pin(inner),
    }
}

const EXPECTED_SPAN_COUNTS: [(&str, usize); 6] = [
    ("cmp01_price_batch", 2),
    ("cmp01_reserve_stock", 3),
    ("cmp01_pack_item", 8),
    ("cmp01_seal_box", 2),
    ("cmp01_ship_order", 2),
    ("cmp01_summarize", 1),
];
const EXPECTED_SPAN_COUNT: usize = 18;

const ALLOWED_ATTRIBUTE_KEYS: [&str; 12] = [
    "perennial.task.id",
    "perennial.task.name",
    "perennial.queue.name",
    "perennial.attempt",
    "perennial.worker.id",
    "perennial.execution",
    "perennial.workflow.id",
    "perennial.step.seq",
    "perennial.workflow.root_id",
    "perennial.seat_end",
    "error.type",
    "perennial.attempt.end",
];

const PAYLOAD_LIKE_KEYS: [&str; 6] = ["input", "output", "result", "payload", "value", "approver"];

const TREE_ATTRIBUTE_KEYS: [&str; 18] = [
    "perennial.workflow.id",
    "perennial.workflow.name",
    "perennial.workflow.form",
    "perennial.workflow.version",
    "perennial.workflow.root_id",
    "perennial.workflow.depth",
    "perennial.workflow.origin",
    "perennial.workflow.end",
    "perennial.wake_up.generation",
    "perennial.worker.id",
    "perennial.wake_up.end",
    "perennial.wake_up.steps_recorded",
    "perennial.step.seq",
    "perennial.step.kind",
    "perennial.step.end",
    "perennial.wait.kind",
    "perennial.wait.outcome",
    "error.type",
];

fn batch() -> Batch {
    Batch {
        batch_id: "obs03batch7f3a".to_owned(),
        orders: vec![
            Order {
                order_id: "obs03order1".to_owned(),
                items: vec![
                    "obs03itema".to_owned(),
                    "obs03itemb".to_owned(),
                    "obs03itemc".to_owned(),
                ],
                damaged_item: None,
            },
            Order {
                order_id: "obs03order2".to_owned(),
                items: vec!["obs03itemd".to_owned(), "obs03iteme".to_owned()],
                damaged_item: None,
            },
            Order {
                order_id: "obs03order3".to_owned(),
                items: vec![
                    "obs03itemf".to_owned(),
                    "obs03itemg".to_owned(),
                    "obs03itemh".to_owned(),
                ],
                damaged_item: Some("obs03itemg".to_owned()),
            },
        ],
    }
}

fn expected_report(batch: &Batch) -> BatchReport {
    let shipped: Vec<String> = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_none())
        .map(|order| order.order_id.clone())
        .collect();
    let failed: Vec<(String, String)> = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_some())
        .map(|order| (order.order_id.clone(), PACK_FAILED.to_owned()))
        .collect();
    BatchReport {
        batch_id: batch.batch_id.clone(),
        shipped,
        failed,
    }
}

fn expected_effects(batch: &Batch) -> invariants::EffectSet {
    let mut effects = invariants::EffectSet::new();
    effects.insert(
        "price".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    effects.insert(
        "reserve".to_owned(),
        batch
            .orders
            .iter()
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "pack".to_owned(),
        batch
            .orders
            .iter()
            .flat_map(|order| {
                order
                    .items
                    .iter()
                    .filter(|item| order.damaged_item.as_deref() != Some(item.as_str()))
                    .map(|item| format!("{}:{item}", order.order_id))
            })
            .collect(),
    );
    effects.insert(
        "seal".to_owned(),
        batch
            .orders
            .iter()
            .filter(|order| order.damaged_item.is_none())
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "ship".to_owned(),
        batch
            .orders
            .iter()
            .filter(|order| order.damaged_item.is_none())
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "summary".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    effects
}

fn sentinels(batch: &Batch) -> Vec<String> {
    let mut values = vec![batch.batch_id.clone(), APPROVER.to_owned()];
    for order in &batch.orders {
        values.push(order.order_id.clone());
        values.extend(order.items.iter().cloned());
    }
    values
}

async fn wait_open(app: &Client, run: &FulfilOrderRef) -> bool {
    invariants::steps(app, run)
        .await
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
}

async fn wait_order_open(app: &Client, run: &FulfilOrderRef, order_id: &str) {
    wait_until(
        async || wait_open(app, run).await.then_some(()),
        STEP_BOUND,
        &format!("the approval wait of {order_id}"),
    )
    .await;
}

async fn order_runs(
    app: &Client,
    root: &fulfilment::FulfilBatchRef,
) -> BTreeMap<String, FulfilOrderRef> {
    let mut found = BTreeMap::new();
    for order in batch().orders {
        let node = format!("order_{}", order.order_id);
        let read = async || invariants::step_run_id(app, root, StepAddress::Node(&node)).await;
        let run_id = wait_until(
            read,
            STEP_BOUND,
            &format!("the durable run of node order_{}", order.order_id),
        )
        .await;
        let workflow_id = invariants::workflow_id(run_id, &format!("order_{}", order.order_id));
        let _previous = found.insert(order.order_id, fulfilment::fulfil_order_ref(workflow_id));
    }
    found
}

async fn signal_order(app: &Client, run: &FulfilOrderRef, order_id: &str) {
    let sent = app
        .signal(
            run,
            fulfilment::APPROVED.with_match_key(
                Approved {
                    approver: APPROVER.to_owned(),
                },
                order_id,
            ),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("signal to {order_id}: {other:?}"),
    }
}

/// Which step made each task run and each child run, by the id text of the run that the step made: (workflow run id
/// text, step number).
#[derive(Debug, Default)]
struct StepsOfRuns {
    of_task_run: BTreeMap<String, (String, u32)>,
    of_child_run: BTreeMap<String, (String, u32)>,
}

async fn steps_of_run<W: WorkflowRef>(
    app: &Client,
    run: &W,
    run_text: &str,
    made: &mut StepsOfRuns,
) {
    for facts in invariants::steps(app, run).await {
        let number = facts.number();
        let at = (run_text.to_owned(), number);
        match invariants::step_run_id(app, run, StepAddress::Number(number)).await {
            Some(RunId::Task(id)) => {
                let _previous = made.of_task_run.insert(id.to_string(), at);
            }
            Some(RunId::Workflow(id)) => {
                let _previous = made.of_child_run.insert(id.to_string(), at);
            }
            None => {}
        }
    }
}

/// The generation of the last wake-up of `run`, once it ended `Suspended`.
async fn suspended_generation<W: WorkflowRef>(app: &Client, run: &W, what: &str) -> String {
    wait_until(
        async || {
            let last = invariants::history(app, run)
                .await
                .into_iter()
                .filter_map(|row| match row.event {
                    WorkflowRunEvent::WakeUpEnded {
                        generation,
                        ended_how,
                        ..
                    } => Some((generation, ended_how)),
                    _ => None,
                })
                .max_by_key(|(generation, _)| *generation);
            match last {
                Some((generation, WakeUpEndCode::Suspended | WakeUpEndCode::ReArmed)) => {
                    Some(generation.to_string())
                }
                Some(_) | None => None,
            }
        },
        STEP_BOUND,
        what,
    )
    .await
}

/// The generation of the wake-up of the ended `run` that opened its one wait for a signal: the wake-up during which the
/// wait was recorded. It can stay on its seat while the wait is open, so the history has it only after its end.
async fn opening_generation(app: &Client, run: &FulfilOrderRef) -> String {
    let recorded: Vec<_> = invariants::steps(app, run)
        .await
        .into_iter()
        .filter_map(|step| match step {
            StepFacts::Ended(ended) if ended.kind == StepKind::WaitForFirst => {
                Some(ended.recorded_at)
            }
            _ => None,
        })
        .collect();
    let [recorded_at] = recorded[..] else {
        panic!("{}: one ended wait, not {recorded:?}", run.id());
    };
    let openers: Vec<u64> = invariants::history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded {
                generation,
                began_at,
                ended_at,
                ..
            } if (began_at..=ended_at).contains(&recorded_at) => Some(generation),
            _ => None,
        })
        .collect();
    let [opener] = openers[..] else {
        panic!(
            "{}: one wake-up recorded the wait, not {openers:?}",
            run.id()
        );
    };
    opener.to_string()
}

fn parent_of<'a>(
    span: &CollectedSpan,
    by_id: &BTreeMap<&str, &'a CollectedSpan>,
) -> &'a CollectedSpan {
    by_id
        .get(span.parent_span_id.as_str())
        .unwrap_or_else(|| panic!("{} has no parent span", span.name))
}

/// An attempt is under the span of its own step, a child run under the step span that started it, and a wait span stays
/// under the wake-up span that opened it.
fn check_tree_links(result: &RunResult) {
    let by_id: BTreeMap<&str, &CollectedSpan> = result
        .spans
        .iter()
        .filter(|span| !span.attributes.contains_key("perennial.task.name"))
        .map(|span| (span.span_id.as_str(), span))
        .collect();
    let step_of = |span: &CollectedSpan| {
        (
            attribute_text(span, "perennial.workflow.id"),
            attribute_text(span, "perennial.step.seq"),
        )
    };
    let text_of = |at: &(String, u32)| (at.0.clone(), at.1.to_string());

    // Every id on a span is in the API text form, as `to_string()` of the id gives it.
    for span in &result.spans {
        if span.attributes.contains_key("perennial.workflow.root_id") {
            // guarantee: E09p
            assert_eq!(
                attribute_text(span, "perennial.workflow.root_id"),
                result.root_run_text,
                "{}",
                span.name
            );
        }
        if span.attributes.contains_key("perennial.worker.id") {
            // guarantee: E09p
            assert_eq!(
                attribute_text(span, "perennial.worker.id"),
                result.worker,
                "worker of the wake-up span: {}",
                span.name
            );
        }
    }

    for span in result
        .spans
        .iter()
        .filter(|span| span.attributes.contains_key("perennial.task.name"))
    {
        let step_span = parent_of(span, &by_id);
        let made = &result.steps.of_task_run[&attribute_text(span, "perennial.task.id")];
        // guarantee: E09p
        assert_eq!(
            step_of(step_span),
            text_of(made),
            "step of the step span: {}",
            span.name
        );
        let step_number = |found: &CollectedSpan| {
            found
                .attributes
                .get("perennial.step.seq")
                .map(AttributeValue::text)
        };
        // guarantee: E09p
        assert_eq!(
            step_number(span),
            step_number(step_span),
            "step number of the attempt span: {}",
            span.name
        );
    }
    for span in by_id
        .values()
        .filter(|span| span.name.starts_with("perennial.workflow."))
    {
        let uuid = attribute_text(span, "perennial.workflow.id");
        if uuid == result.root_run_text {
            continue;
        }
        let made = &result.steps.of_child_run[&uuid];
        // guarantee: E09p
        assert_eq!(
            step_of(parent_of(span, &by_id)),
            text_of(made),
            "step of the step span: {}",
            span.name
        );
    }
    for span in by_id.values().filter(|span| {
        span.name.starts_with("perennial.wait.")
            && span
                .events
                .iter()
                .any(|event| event.name == "perennial.signal.consumed")
    }) {
        let opener = parent_of(span, &by_id);
        let opened_in = &result.wait_opened_in[&attribute_text(opener, "perennial.workflow.id")];
        // guarantee: E09p
        assert_eq!(
            &attribute_text(opener, "perennial.wake_up.generation"),
            opened_in,
            "generation of the wake-up that opened the wait: {}",
            span.name
        );
    }
}

struct RunResult {
    steps: StepsOfRuns,
    /// Per order run that waited for a signal: the generation of the wake-up that opened that wait.
    wait_opened_in: BTreeMap<String, String>,
    spans: Vec<CollectedSpan>,
    state_trace_id: Option<String>,
    root_run_text: String,
    /// The id text of the one worker.
    worker: String,
}

async fn wait_for_trace_ready(collector: &Collector, root_run_text: &str) -> Vec<CollectedSpan> {
    wait_until(
        async || {
            let spans = collector.spans();
            let attempts = spans
                .iter()
                .filter(|span| span.attributes.contains_key("perennial.task.name"))
                .count();
            let root_seen = spans.iter().any(|span| {
                span.name.starts_with("perennial.workflow.")
                    && span
                        .attributes
                        .get("perennial.workflow.id")
                        .map(AttributeValue::text)
                        .as_deref()
                        == Some(root_run_text)
            });
            (attempts >= EXPECTED_SPAN_COUNT && root_seen).then_some(spans)
        },
        STEP_BOUND,
        "all attempt spans and the root workflow run span at the collector",
    )
    .await
}

async fn run_scenario(scenario: Scenario) -> RunResult {
    let mut scenario = scenario;
    let url = scenario.url.clone();
    let collector = start_collector();
    let endpoint = collector.endpoint().to_owned();
    let worker = scenario
        .workers
        .start(
            Selection {
                program: Program::ObservedFulfilment,
                mode: Mode::SharedAsync,
                build: Build::Standard,
            },
            "w1",
            &[(OTLP_ENDPOINT_VARIABLE, endpoint.as_str())],
        )
        .expect("the observed worker starts");
    let app =
        producer(observed_fulfilment::definitions(Mode::SharedAsync), &url).expect("the producer");
    wait_for_workers(&app, 1).await;
    let worker_pid = scenario.workers.pid(worker);
    let worker_text = serving_worker_id(&app, worker_pid).await.to_string();
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("open the pack gate");
    let batch_input = batch();
    global::set_text_map_propagator(TestPropagator);
    let started = when_range_open(async || {
        in_caller_span(
            caller_span(),
            app.start(fulfilment::fulfil_batch_call(
                fulfilment::plan_of_mode(Mode::SharedAsync),
                batch_input.clone(),
            )),
        )
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start the batch: {other:?}"),
    };
    let state = app.state(&root).await.expect("state of the root run");
    let state_trace_id = state.trace_id.clone();
    let root_run_text = root.id().to_string();
    let orders = order_runs(&app, &root).await;
    for order_id in APPROVED_ORDERS {
        let run = orders.get(order_id).expect("order run");
        wait_order_open(&app, run, order_id).await;
        signal_order(&app, run, order_id).await;
    }
    let end = wait_for_end(&app, &root, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the batch did not complete: {failure:?}"));
    let expected = expected_report(&batch());
    // guarantee: E09p
    assert_eq!(end, expected, "the batch report");
    let mut wait_opened_in: BTreeMap<String, String> = BTreeMap::new();
    for order_id in APPROVED_ORDERS {
        let run = orders.get(order_id).expect("order run");
        let generation = opening_generation(&app, run).await;
        let _previous = wait_opened_in.insert(run.id().to_string(), generation);
    }
    let end_text = completed_text(&end);
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &end_text).await;
    check_fresh_app_reads(
        observed_fulfilment::definitions(Mode::SharedAsync),
        &url,
        &[(root.clone(), end_text)],
    )
    .await;
    invariants::check_effects_once(&url, &expected_effects(&batch())).await;
    invariants::check_no_stuck_run(&app).await;
    let mut steps = StepsOfRuns::default();
    steps_of_run(&app, &root, &root_run_text, &mut steps).await;
    for run in orders.values() {
        steps_of_run(&app, run, &run.id().to_string(), &mut steps).await;
        let pack = wait_step_run_id(&app, run, StepAddress::Number(2), "the pack run").await;
        let pack = fulfilment::pack_order_ref(invariants::workflow_id(pack, "the pack run"));
        steps_of_run(&app, &pack, &pack.id().to_string(), &mut steps).await;
    }
    let _ = wait_for_trace_ready(&collector, &root_run_text).await;
    let exit = scenario.workers.get(worker).terminate().expect("w1 stops");
    match exit {
        WorkerExit::Code(code) => {
            // guarantee: O16
            assert_eq!(code, 0, "worker exit code {code}")
        }
        other => panic!("worker exit {other:?}"),
    }
    let leaked = scenario
        .workers
        .get(worker)
        .leaked_children()
        .expect("the leaked children");
    // guarantee: O5
    assert!(leaked.is_empty(), "w1 left child processes: {leaked:?}");
    let spans = wait_for_trace_ready(&collector, &root_run_text).await;
    drop(collector);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    RunResult {
        steps,
        wait_opened_in,
        spans,
        state_trace_id,
        root_run_text,
        worker: worker_text,
    }
}

fn check_no_payload_attributes(spans: &[CollectedSpan], sentinels: &[String]) {
    for span in spans {
        for (key, value) in &span.attributes {
            let lower = key.to_lowercase();
            // guarantee: E15
            assert!(
                !PAYLOAD_LIKE_KEYS.iter().any(|word| lower.contains(*word)),
                "{} {key} {}",
                span.name,
                value.text()
            );
            let text = value.text();
            for sentinel in sentinels {
                // guarantee: E14p
                assert!(
                    !text.contains(sentinel.as_str()),
                    "{} {key} {text}",
                    span.name
                );
            }
        }
        for sentinel in sentinels {
            assert!(!span.name.contains(sentinel.as_str()), "{}", span.name);
        }
        for event in &span.events {
            for sentinel in sentinels {
                assert!(
                    !event.name.contains(sentinel.as_str()),
                    "{} {}",
                    span.name,
                    event.name
                );
            }
            for (key, value) in &event.attributes {
                let lower = key.to_lowercase();
                assert!(
                    !PAYLOAD_LIKE_KEYS.iter().any(|word| lower.contains(*word)),
                    "{} {} {key} {}",
                    span.name,
                    event.name,
                    value.text()
                );
                let text = value.text();
                for sentinel in sentinels {
                    assert!(
                        !text.contains(sentinel.as_str()),
                        "{} {} {key} {text}",
                        span.name,
                        event.name
                    );
                }
            }
        }
    }
}

fn attribute_text(span: &CollectedSpan, key: &str) -> String {
    match span.attributes.get(key) {
        Some(AttributeValue::Text(text)) => text.clone(),
        Some(AttributeValue::Int(number)) => number.to_string(),
        None => panic!("{}: no attribute {key}", span.name),
    }
}

fn check_wake_up_parent(span: &CollectedSpan, by_id: &BTreeMap<&str, &CollectedSpan>) {
    let parent = by_id
        .get(span.parent_span_id.as_str())
        .copied()
        .unwrap_or_else(|| panic!("wake-up span {} has no parent in the tree", span.name));
    assert!(
        parent.name.starts_with("perennial.workflow."),
        "wake-up span {} is not under a run span",
        span.name
    );
    assert_eq!(
        attribute_text(parent, "perennial.workflow.id"),
        attribute_text(span, "perennial.workflow.id")
    );
}

fn check_step_parent(span: &CollectedSpan, by_id: &BTreeMap<&str, &CollectedSpan>) {
    let parent = by_id
        .get(span.parent_span_id.as_str())
        .copied()
        .unwrap_or_else(|| panic!("span {} has no parent in the tree", span.name));
    assert!(
        parent.name.starts_with("perennial.wake_up."),
        "step span {} is not under a wake-up span",
        span.name
    );
    assert_eq!(
        attribute_text(parent, "perennial.workflow.id"),
        attribute_text(span, "perennial.workflow.id")
    );
}

fn check_attempt_parent(span: &CollectedSpan, by_id: &BTreeMap<&str, &CollectedSpan>) {
    let parent = by_id
        .get(span.parent_span_id.as_str())
        .copied()
        .unwrap_or_else(|| panic!("attempt span {} has no parent in the tree", span.name));
    assert!(
        parent.name.starts_with("perennial.step."),
        "attempt span {} is not under a step span",
        span.name
    );
    assert_eq!(
        attribute_text(parent, "perennial.workflow.id"),
        attribute_text(span, "perennial.workflow.id")
    );
}

fn check_trace_tree(spans: &[CollectedSpan], root_trace: &str, root_run_text: &str) {
    let tree: Vec<&CollectedSpan> = spans
        .iter()
        .filter(|span| !span.attributes.contains_key("perennial.task.name"))
        .collect();
    assert!(
        !tree.is_empty(),
        "the collector has only {} task attempt spans and no run span, wake-up span or step span; span names: {:?}",
        spans.len(),
        spans
            .iter()
            .map(|span| span.name.as_str())
            .collect::<BTreeSet<_>>()
    );
    let strays: Vec<&CollectedSpan> = spans
        .iter()
        .filter(|span| span.trace_id.as_str() != root_trace)
        .collect();
    assert!(
        strays.is_empty(),
        "{} spans are outside the trace of the root start, for example {}",
        strays.len(),
        strays.first().map(|span| span.name.as_str()).unwrap_or("")
    );
    let by_id: BTreeMap<&str, &CollectedSpan> = tree
        .iter()
        .map(|span| (span.span_id.as_str(), *span))
        .collect();
    assert_eq!(by_id.len(), tree.len(), "duplicate span ids in the tree");
    let attempts: Vec<&CollectedSpan> = spans
        .iter()
        .filter(|span| span.attributes.contains_key("perennial.task.name"))
        .collect();
    let run_spans: Vec<&CollectedSpan> = tree
        .iter()
        .copied()
        .filter(|span| span.name.starts_with("perennial.workflow."))
        .collect();
    let wake_spans: Vec<&CollectedSpan> = tree
        .iter()
        .copied()
        .filter(|span| span.name.starts_with("perennial.wake_up."))
        .collect();
    let step_spans: Vec<&CollectedSpan> = tree
        .iter()
        .copied()
        .filter(|span| span.name.starts_with("perennial.step."))
        .collect();
    let wait_spans: Vec<&CollectedSpan> = tree
        .iter()
        .copied()
        .filter(|span| span.name.starts_with("perennial.wait."))
        .collect();
    assert!(
        !run_spans.is_empty()
            && !wake_spans.is_empty()
            && !step_spans.is_empty()
            && !wait_spans.is_empty(),
        "the tree lacks a run, wake-up, step or wait span: {:?}",
        tree.iter()
            .map(|span| span.name.as_str())
            .collect::<BTreeSet<_>>()
    );
    let roots: Vec<&CollectedSpan> = run_spans
        .iter()
        .copied()
        .filter(|span| !by_id.contains_key(span.parent_span_id.as_str()))
        .collect();
    assert_eq!(
        roots.len(),
        1,
        "{} root spans in the tree, expected one run span",
        roots.len()
    );
    let root = roots[0];
    assert_eq!(root.name, "perennial.workflow.cmp01_fulfil_batch");
    assert_eq!(root.parent_span_id, CALLER_SPAN_ID_TEXT);
    assert_eq!(attribute_text(root, "perennial.workflow.id"), root_run_text);
    for span in &tree {
        let unknown: Vec<&String> = span
            .attributes
            .keys()
            .filter(|key| !TREE_ATTRIBUTE_KEYS.contains(&key.as_str()))
            .collect();
        assert!(
            unknown.is_empty(),
            "{}: unexpected tree attributes {unknown:?}",
            span.name
        );
    }
    for span in run_spans
        .iter()
        .copied()
        .filter(|span| span.span_id != root.span_id)
    {
        let parent = by_id
            .get(span.parent_span_id.as_str())
            .copied()
            .unwrap_or_else(|| panic!("child run span {} has no parent in the tree", span.name));
        assert!(
            parent.name.starts_with("perennial.step."),
            "child run span {} is not under a parent step span",
            span.name
        );
    }
    for span in &wake_spans {
        check_wake_up_parent(span, &by_id);
    }
    for span in step_spans.iter().chain(&wait_spans) {
        check_step_parent(span, &by_id);
    }
    for span in &attempts {
        check_attempt_parent(span, &by_id);
    }
    let price_attempts: Vec<&CollectedSpan> = attempts
        .iter()
        .copied()
        .filter(|span| attribute_text(span, "perennial.task.name") == "cmp01_price_batch")
        .collect();
    assert_eq!(price_attempts.len(), 2);
    let price_parents: HashSet<&str> = price_attempts
        .iter()
        .map(|span| span.parent_span_id.as_str())
        .collect();
    assert_eq!(
        price_parents.len(),
        1,
        "the price retry moved to another step span"
    );
    let waits_with_signal = wait_spans
        .iter()
        .filter(|span| {
            span.events
                .iter()
                .any(|event| event.name == "perennial.signal.consumed")
        })
        .count();
    assert_eq!(waits_with_signal, 2);
    let runs_with_signal: Vec<&CollectedSpan> = run_spans
        .iter()
        .copied()
        .filter(|span| {
            span.events
                .iter()
                .any(|event| event.name == "perennial.signal.accepted")
        })
        .collect();
    assert_eq!(runs_with_signal.len(), 2);
    for span in &runs_with_signal {
        let accepted = span
            .events
            .iter()
            .filter(|event| event.name == "perennial.signal.accepted")
            .count();
        let consumed = span
            .events
            .iter()
            .filter(|event| event.name == "perennial.signal.consumed")
            .count();
        assert_eq!(accepted, 1, "{}: signal accepted count", span.name);
        assert_eq!(consumed, 1, "{}: signal consumed count", span.name);
    }
    let attempt_keys: HashSet<(String, String, String)> = attempts
        .iter()
        .map(|span| {
            (
                attribute_text(span, "perennial.task.id"),
                attribute_text(span, "perennial.attempt"),
                span.parent_span_id.clone(),
            )
        })
        .collect();
    assert_eq!(attempt_keys.len(), attempts.len(), "duplicate attempt span");
    let wake_keys: HashSet<(String, String)> = wake_spans
        .iter()
        .map(|span| {
            (
                attribute_text(span, "perennial.workflow.id"),
                attribute_text(span, "perennial.wake_up.generation"),
            )
        })
        .collect();
    assert_eq!(wake_keys.len(), wake_spans.len(), "duplicate wake-up span");
    check_no_payload_attributes(spans, &sentinels(&batch()));
}

fn hex_32(text: &str) -> bool {
    text.len() == 32
        && text
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn hex_16(text: &str) -> bool {
    text.len() == 16
        && text
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_03_exports_attempt_spans_without_payloads() {
    let result = run_scenario(
        Scenario::start(WORKER, "obs03spans")
            .await
            .expect("the scenario starts"),
    )
    .await;
    let spans: Vec<CollectedSpan> = result
        .spans
        .iter()
        .filter(|span| span.attributes.contains_key("perennial.task.name"))
        .cloned()
        .collect();
    assert_eq!(
        spans.len(),
        EXPECTED_SPAN_COUNT,
        "{} spans, expected {}",
        spans.len(),
        EXPECTED_SPAN_COUNT
    );
    let mut names: BTreeMap<String, usize> = BTreeMap::new();
    for span in &spans {
        let task_name = match span.attributes.get("perennial.task.name") {
            Some(AttributeValue::Text(text)) => text.clone(),
            other => panic!("{}: no perennial.task.name {other:?}", span.name),
        };
        *names.entry(task_name).or_insert(0) += 1;
    }
    let expected_counts: BTreeMap<String, usize> = EXPECTED_SPAN_COUNTS
        .iter()
        .map(|(name, count)| ((*name).to_owned(), *count))
        .collect();
    assert_eq!(names, expected_counts);
    for span in &spans {
        let task_name = match span.attributes.get("perennial.task.name") {
            Some(AttributeValue::Text(text)) => text.clone(),
            other => panic!("{}: no perennial.task.name {other:?}", span.name),
        };
        assert_eq!(span.name, format!("perennial.task.{task_name}"));
        assert!(hex_32(&span.trace_id), "{}", span.trace_id);
        assert!(hex_16(&span.span_id), "{}", span.span_id);
        let unknown: Vec<&String> = span
            .attributes
            .keys()
            .filter(|key| !ALLOWED_ATTRIBUTE_KEYS.contains(&key.as_str()))
            .collect();
        assert!(
            unknown.is_empty(),
            "{}: unexpected attributes {unknown:?}",
            span.name
        );
    }
    check_no_payload_attributes(&spans, &sentinels(&batch()));
    // The run carries the trace id of the caller's active span.
    let state_trace_id = result.state_trace_id.as_deref().unwrap_or_else(|| {
        panic!("the root run has no trace id; the Rust client sent no trace of a caller span")
    });
    assert!(hex_32(state_trace_id), "{state_trace_id}");
    assert_eq!(state_trace_id, CALLER_TRACE_ID_TEXT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_03_collector_has_one_trace_tree_of_run_wake_up_and_step_spans() {
    let result = run_scenario(
        Scenario::start(WORKER, "obs03tree")
            .await
            .expect("the scenario starts"),
    )
    .await;
    let root_trace = result
        .state_trace_id
        .as_deref()
        .expect("the state of the root run names its trace id");
    check_trace_tree(&result.spans, root_trace, &result.root_run_text);
    check_tree_links(&result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_03_a_wake_up_on_a_second_worker_is_under_the_span_of_the_same_run() {
    let mut scenario = Scenario::start(WORKER, "obs03move")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let collector = start_collector();
    let endpoint = collector.endpoint().to_owned();
    let selection = Selection {
        program: Program::ObservedFulfilment,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let env = [(OTLP_ENDPOINT_VARIABLE, endpoint.as_str())];
    let first = scenario
        .workers
        .start(selection, "w1", &env)
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app =
        producer(observed_fulfilment::definitions(Mode::SharedAsync), &url).expect("the producer");
    let _first_id = serving_worker_id(&app, first_pid).await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("open the pack gate");
    global::set_text_map_propagator(TestPropagator);
    let order_id = "obs03moved";
    let input = order_input(
        Order {
            order_id: order_id.to_owned(),
            items: vec!["obs03itemz".to_owned()],
            damaged_item: None,
        },
        Prices {
            batch_id: order_id.to_owned(),
            unit_cents: UNIT_PRICE_CENTS,
        },
    );
    let started = when_range_open(async || {
        in_caller_span(
            caller_span(),
            app.start(fulfilment::fulfil_order_call(
                fulfilment::plan_of_mode(Mode::SharedAsync),
                input.clone(),
            )),
        )
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start the order: {other:?}"),
    };

    // The first worker suspends the run at its wait and stops; only then does the signal arrive, so the second worker
    // runs the wake-up that consumes it, and it has the run span only from what the run stores.
    wait_order_open(&app, &run, order_id).await;
    let _generation =
        suspended_generation(&app, &run, "the order suspended at its approval wait").await;
    let second = scenario
        .workers
        .start(selection, "w2", &env)
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let second_id = serving_worker_id(&app, second_pid).await;
    let exit = scenario.workers.get(first).terminate().expect("w1 stops");
    assert!(matches!(exit, WorkerExit::Code(0)), "{exit:?}");
    signal_order(&app, &run, order_id).await;
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert!(end.is_ok(), "{end:?}");

    let uuid = run.id().to_string();
    let second_text = second_id.to_string();
    let of_the_run = |prefix: &str| -> Vec<CollectedSpan> {
        collector
            .spans()
            .into_iter()
            .filter(|span| {
                span.name.starts_with(prefix)
                    && span
                        .attributes
                        .get("perennial.workflow.id")
                        .map(AttributeValue::text)
                        .as_deref()
                        == Some(uuid.as_str())
            })
            .collect()
    };
    let moved = || -> Vec<CollectedSpan> {
        of_the_run("perennial.wake_up.")
            .into_iter()
            .filter(|span| attribute_text(span, "perennial.worker.id") == second_text)
            .collect()
    };
    wait_until(
        async || {
            (!moved().is_empty() && !of_the_run("perennial.workflow.").is_empty()).then_some(())
        },
        STEP_BOUND,
        "the run span and a wake-up span of the second worker",
    )
    .await;
    let run_spans = of_the_run("perennial.workflow.");
    assert_eq!(run_spans.len(), 1, "{run_spans:?}");
    let run_span = &run_spans[0];
    // guarantee: E09p
    assert_eq!(
        (run_span.trace_id.as_str(), run_span.parent_span_id.as_str()),
        (CALLER_TRACE_ID_TEXT, CALLER_SPAN_ID_TEXT),
        "span of the wake-up on the second worker: {run_span:?}"
    );
    for span in moved() {
        // guarantee: E09p
        assert_eq!(
            (span.trace_id.as_str(), span.parent_span_id.as_str()),
            (CALLER_TRACE_ID_TEXT, run_span.span_id.as_str()),
            "span of the wake-up on the second worker: {span:?}"
        );
    }
    let exit = scenario.workers.get(second).terminate().expect("w2 stops");
    assert!(matches!(exit, WorkerExit::Code(0)), "{exit:?}");
    drop(collector);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
