//! Scenario OBS-01 metrics: the worker metrics endpoint compared with the history of one composed run, and the series
//! of open waits, signals and end hooks compared with one run that takes one of two signals.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use perennial::{
    Client, CommandOutcome, RunningSteps, SignalOutcome, StartOutcome, StepFacts, StepKind,
    WaitError, WebUi, WorkflowRef,
};
use perennial_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::fulfilment::{
    self, Approved, Batch, BatchReport, FulfilBatchRef, FulfilOrderRef, Order, PACK_GATE, Plan,
    Prices, UNIT_PRICE_CENTS, order_input,
};
use perennial_e2e::programs::observed_metrics::{
    self, LETTER, Letter, METRICS_PORT_VARIABLE, ReceiverIn, ReceiverOut,
};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const APPROVER: &str = "obs01metricsapprover";
const ORDER_ID: &str = "o1";

type Labels = BTreeMap<String, String>;
type Series = BTreeMap<String, Vec<(Labels, f64)>>;

fn batch() -> Batch {
    Batch {
        batch_id: "obs01m-batch".to_owned(),
        orders: vec![Order {
            order_id: ORDER_ID.to_owned(),
            items: vec!["a".to_owned()],
            damaged_item: None,
        }],
    }
}

fn expected_report() -> BatchReport {
    BatchReport {
        batch_id: "obs01m-batch".to_owned(),
        shipped: vec![ORDER_ID.to_owned()],
        failed: Vec::new(),
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("bind a local port for the metrics endpoint");
    listener
        .local_addr()
        .expect("the local address of the metrics endpoint")
        .port()
}

fn http_get(port: u16, path: &str) -> Option<(u16, Vec<u8>)> {
    let address = SocketAddr::from((Ipv6Addr::LOCALHOST, port));
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(500)).ok()?;
    let _timeouts = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let request = format!("GET {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&response[..split]);
    let status = head
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse::<u16>()
        .ok()?;
    Some((status, response[split + 4..].to_vec()))
}

fn parse_labels(text: &str) -> Labels {
    let mut labels = BTreeMap::new();
    let mut chars = text.chars().peekable();
    while let Some(first) = chars.next() {
        if first == ' ' || first == ',' {
            continue;
        }
        let mut key = String::new();
        key.push(first);
        while let Some(&next) = chars.peek() {
            let _ = chars.next();
            if next == '=' {
                break;
            }
            key.push(next);
        }
        if chars.peek() != Some(&'"') {
            continue;
        }
        let _ = chars.next();
        let mut value = String::new();
        let mut escaped = false;
        for next in chars.by_ref() {
            if escaped {
                value.push(next);
                escaped = false;
            } else if next == '\\' {
                escaped = true;
            } else if next == '"' {
                break;
            } else {
                value.push(next);
            }
        }
        let _ = labels.insert(key, value);
    }
    labels
}

fn parse_metrics(text: &str) -> Series {
    let mut series: Series = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name_part, value_text)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(value) = value_text.parse::<f64>() else {
            continue;
        };
        let (name, labels) = match name_part.split_once('{') {
            Some((name, rest)) => (name.to_owned(), parse_labels(rest.trim_end_matches('}'))),
            None => (name_part.to_owned(), Labels::new()),
        };
        series.entry(name).or_default().push((labels, value));
    }
    series
}

fn metric_total(series: &Series, name: &str, wanted: &[(&str, &str)]) -> f64 {
    series
        .get(name)
        .map(|samples| {
            samples
                .iter()
                .filter(|(labels, _)| {
                    wanted.iter().all(|(key, expected)| {
                        labels.get(*key).map(String::as_str) == Some(*expected)
                    })
                })
                .map(|(_, value)| *value)
                .sum()
        })
        .unwrap_or(0.0)
}

fn scrape(port: u16) -> Option<Series> {
    let (status, body) = http_get(port, "/metrics")?;
    if status != 200 {
        return None;
    }
    let parsed = parse_metrics(&String::from_utf8_lossy(&body));
    parsed
        .contains_key("perennial_worker_info")
        .then_some(parsed)
}

/// The open waits by kind that the metrics route of the web UI gives. The route reads the database at the first
/// request, and then at most once in 15 seconds.
async fn open_waits(web: &WebUi) -> BTreeMap<String, f64> {
    let answer = web.handle(perennial::WebUiRequest::get("/metrics")).await;
    let body = String::from_utf8_lossy(&answer.body);
    assert_eq!(answer.status, 200, "{body}");
    parse_metrics(&body)
        .remove("perennial_workflow_open_waits")
        .unwrap_or_default()
        .into_iter()
        .map(|(mut labels, value)| (labels.remove("kind").unwrap_or_default(), value))
        .collect()
}

/// The open waits by kind when only `WAIT_FOR_FIRST` waits may be open, and `waits` of them are.
fn waits_for_first(waits: f64) -> BTreeMap<String, f64> {
    [
        ("SLEEP", 0.0),
        ("SIGNAL_WAIT", 0.0),
        ("WAIT_FOR_FIRST", waits),
        ("WAIT_FOR_ALL", 0.0),
        ("STOP_STEPS", 0.0),
    ]
    .into_iter()
    .map(|(kind, value)| (kind.to_owned(), value))
    .collect()
}

/// Whether a wait for the first of some arrivals is open in `run`.
async fn wait_open(app: &Client, run: &impl WorkflowRef) -> bool {
    invariants::steps(app, run)
        .await
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
}

struct CatalogMetric {
    labels: BTreeSet<String>,
    /// The values of each label whose list in the catalog is closed.
    closed_values: BTreeMap<String, BTreeSet<String>>,
}

const CATALOG: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../core/telemetry/src/telemetry/catalog_snapshot.txt"
);

/// The metrics of the catalog snapshot, by their Prometheus name.
fn metric_catalog() -> BTreeMap<String, CatalogMetric> {
    let text = std::fs::read_to_string(CATALOG).expect("the metric catalog snapshot");
    let mut catalog: BTreeMap<String, CatalogMetric> = BTreeMap::new();
    let mut current = String::new();
    for line in text.lines() {
        if let Some(name) = line.strip_prefix("  prometheus: ") {
            current = name.to_owned();
            let _previous = catalog.insert(
                current.clone(),
                CatalogMetric {
                    labels: BTreeSet::new(),
                    closed_values: BTreeMap::new(),
                },
            );
            continue;
        }
        let Some(rest) = line.strip_prefix("  label ") else {
            continue;
        };
        let Some((head, listed)) = rest.split_once("): ") else {
            continue;
        };
        let Some((label, _key)) = head.split_once(" (") else {
            continue;
        };
        let metric = catalog.get_mut(&current).expect("the metric of the label");
        let _new = metric.labels.insert(label.to_owned());
        if listed.starts_with('"') && !listed.contains("declared") {
            let values = listed
                .split('"')
                .skip(1)
                .step_by(2)
                .map(str::to_owned)
                .collect();
            let _previous = metric.closed_values.insert(label.to_owned(), values);
        }
    }
    catalog
}

/// The catalog name of a served series: a histogram serves `_bucket`, `_sum` and `_count` series.
fn family_of<'a>(served: &'a str, catalog: &BTreeMap<String, CatalogMetric>) -> &'a str {
    ["_bucket", "_sum", "_count"]
        .iter()
        .filter_map(|suffix| served.strip_suffix(suffix))
        .find(|base| catalog.contains_key(*base))
        .unwrap_or(served)
}

/// Whether `value` holds a run id, a worker id or a uuid.
fn holds_an_id(value: &str) -> bool {
    let prefixed = ["tr_", "wr_", "wk_"].iter().any(|prefix| {
        value.split_once(prefix).is_some_and(|(_, rest)| {
            rest.chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                .count()
                >= 8
        })
    });
    let uuid = value.as_bytes().windows(36).any(|window| {
        window.iter().enumerate().all(|(at, byte)| {
            if [8, 13, 18, 23].contains(&at) {
                *byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
    });
    prefixed || uuid
}

fn check_one_catalog(metrics: &Series) {
    let catalog = metric_catalog();
    let task_names = [
        "cmp01_price_batch",
        "cmp01_reserve_stock",
        "cmp01_pack_item",
        "cmp01_seal_box",
        "cmp01_ship_order",
        "cmp01_summarize",
        "(unregistered)",
    ];
    for (served, samples) in metrics {
        let family = family_of(served, &catalog);
        // guarantee: O14
        assert!(
            catalog.contains_key(family),
            "{served} is not in the metric catalog"
        );
        let known = &catalog[family];
        for (labels, _value) in samples {
            for (label, value) in labels {
                let bucket_bound = label == "le" && served.ends_with("_bucket");
                // guarantee: O14
                assert!(
                    known.labels.contains(label) || bucket_bound,
                    "{served}: {label} is not a label of {family} in the catalog"
                );
                // Labels are names, never ids.
                // guarantee: O14
                assert!(
                    !holds_an_id(value),
                    "{served}: the label {label} holds an id: {value}"
                );
                // guarantee: O14
                assert!(
                    known
                        .closed_values
                        .get(label)
                        .is_none_or(|values| values.contains(value)),
                    "{served}: {label}={value} is not a listed value"
                );
                // guarantee: O14
                assert!(
                    label != "task" || task_names.contains(&value.as_str()),
                    "{served}: task={value} is not a task name of the program"
                );
            }
        }
    }
}

/// The points of the counter `name` that this process recorded, as (attributes, value).
fn producer_counts(
    exporter: &InMemoryMetricExporter,
    name: &str,
) -> Vec<(BTreeMap<String, String>, u64)> {
    let mut points = Vec::new();
    for resource in exporter
        .get_finished_metrics()
        .expect("the recorded metrics")
    {
        for scope in resource.scope_metrics() {
            for metric in scope.metrics().filter(|metric| metric.name() == name) {
                let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                    panic!("{name} is not a count");
                };
                for point in sum.data_points() {
                    let attributes = point
                        .attributes()
                        .map(|pair| (pair.key.to_string(), pair.value.to_string()))
                        .collect();
                    points.push((attributes, point.value()));
                }
            }
        }
    }
    points
}

async fn order_run(app: &Client, root: &FulfilBatchRef) -> FulfilOrderRef {
    let node = format!("order_{ORDER_ID}");
    let run_id = wait_until(
        async || invariants::step_run_id(app, root, StepAddress::Node(&node)).await,
        STEP_BOUND,
        &format!("the run of node {node}"),
    )
    .await;
    let workflow_id = invariants::workflow_id(run_id, &node);
    fulfilment::fulfil_order_ref(workflow_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_the_worker_metrics_match_the_history_of_a_composed_run() {
    let mut scenario = Scenario::start(WORKER, "obs01_metrics")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let port = free_port();
    let port_text = port.to_string();
    let selection = Selection {
        program: Program::ObservedMetrics,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[(METRICS_PORT_VARIABLE, &port_text)])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(observed_metrics::definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("the pack gate opens");
    // This process is the producer of the scenario: its own meter records the start call below.
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    let started = when_range_open(async || {
        app.start(fulfilment::fulfil_batch_call(Plan::SharedAsync, batch()))
            .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start fulfil_batch: {other:?}"),
    };
    provider.force_flush().expect("the producer metrics");
    // guarantee: E10p
    assert_eq!(
        producer_counts(&exporter, "perennial.workflow.started"),
        vec![(
            BTreeMap::from([
                (
                    "perennial.workflow.name".to_owned(),
                    "cmp01_fulfil_batch".to_owned()
                ),
                ("perennial.result".to_owned(), "ok".to_owned()),
            ]),
            1
        )],
        "producer count of the workflow start",
    );
    let order = order_run(&app, &root).await;
    wait_until(
        async || {
            invariants::steps(&app, &order)
                .await
                .iter()
                .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
                .then_some(())
        },
        STEP_BOUND,
        "the approval wait open",
    )
    .await;
    let sent = app
        .signal(
            &order,
            fulfilment::APPROVED.with_match_key(
                Approved {
                    approver: APPROVER.to_owned(),
                },
                ORDER_ID,
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let end = wait_for_end(&app, &root, STEP_BOUND + Duration::from_secs(10)).await;
    assert_eq!(end, Ok(expected_report()), "fulfil_batch end");

    wait_until(
        async || {
            let parsed = scrape(port)?;
            let ready = metric_total(&parsed, "perennial_runs_ended_total", &[]) >= 9.0
                && metric_total(&parsed, "perennial_feed_pending_groups", &[]) == 0.0;
            ready.then_some(())
        },
        STEP_BOUND,
        "the metrics counters of the run",
    )
    .await;
    let metrics = scrape(port).expect("the metrics endpoint still serves");

    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_task_attempts_total",
            &[
                ("task", "cmp01_price_batch"),
                ("outcome", "FAILED"),
                ("error_code", "PRICING_BUSY"),
            ]
        ),
        1.0,
        "{:?}",
        metrics.get("perennial_task_attempts_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_task_attempts_total",
            &[("task", "cmp01_price_batch"), ("outcome", "COMPLETED")]
        ),
        1.0,
        "{:?}",
        metrics.get("perennial_task_attempts_total")
    );
    for task_name in [
        "cmp01_reserve_stock",
        "cmp01_pack_item",
        "cmp01_seal_box",
        "cmp01_ship_order",
        "cmp01_summarize",
    ] {
        // guarantee: E10p
        assert_eq!(
            metric_total(
                &metrics,
                "perennial_task_attempts_total",
                &[("task", task_name), ("outcome", "COMPLETED")]
            ),
            1.0,
            "{task_name}: {:?}",
            metrics.get("perennial_task_attempts_total")
        );
    }
    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_task_retries_total",
            &[
                ("task", "cmp01_price_batch"),
                ("error_code", "PRICING_BUSY")
            ]
        ),
        1.0,
        "{:?}",
        metrics.get("perennial_task_retries_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_runs_ended_total",
            &[("family", "workflow"), ("end", "COMPLETED")]
        ),
        3.0,
        "{:?}",
        metrics.get("perennial_runs_ended_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_runs_ended_total",
            &[("family", "task"), ("end", "COMPLETED")]
        ),
        6.0,
        "{:?}",
        metrics.get("perennial_runs_ended_total")
    );

    let client = ledger::connect(&url).await.expect("connect for counters");
    let wake_ups_row = client
        .query_one(
            "SELECT count(*), coalesce(sum(steps_recorded), 0) FROM perennial.perennial_workflow_run_wake_ups",
            &[],
        )
        .await
        .expect("the wake-up rows");
    let wake_ups: i64 = wake_ups_row.get(0);
    let steps_recorded: i64 = wake_ups_row.get(1);
    let feed_events_row = client
        .query_one("SELECT count(*) FROM perennial.perennial_feed_events", &[])
        .await
        .expect("the feed event rows");
    let feed_events: i64 = feed_events_row.get(0);
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_workflow_wake_ups_total", &[]),
        wake_ups as f64,
        "{:?}",
        metrics.get("perennial_workflow_wake_ups_total")
    );
    let recorded_steps = metric_total(&metrics, "perennial_workflow_steps_recorded_total", &[]);
    // guarantee: E10p
    assert!(
        recorded_steps > 0.0 && recorded_steps <= steps_recorded as f64,
        "{recorded_steps} not in 0..={steps_recorded}"
    );
    // guarantee: E10p
    assert!(
        metric_total(
            &metrics,
            "perennial_workflow_wake_up_duration_seconds_count",
            &[]
        ) >= 1.0,
        "{:?}",
        metrics.get("perennial_workflow_wake_up_duration_seconds_count")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_feed_events_total", &[]),
        feed_events as f64,
        "{:?}",
        metrics.get("perennial_feed_events_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_workflow_quarantines_total", &[]),
        0.0,
        "{:?}",
        metrics.get("perennial_workflow_quarantines_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_workflow_hooks_not_started_total", &[]),
        0.0,
        "{:?}",
        metrics.get("perennial_workflow_hooks_not_started_total")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_feed_pending_groups", &[]),
        0.0,
        "{:?}",
        metrics.get("perennial_feed_pending_groups")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_retention_pinned_ranges", &[]),
        0.0,
        "{:?}",
        metrics.get("perennial_retention_pinned_ranges")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_worker_info", &[]),
        1.0,
        "{:?}",
        metrics.get("perennial_worker_info")
    );
    // guarantee: E10p
    assert_eq!(
        metric_total(
            &metrics,
            "perennial_task_run_duration_seconds_count",
            &[("task", "cmp01_summarize")]
        ),
        1.0,
        "{:?}",
        metrics.get("perennial_task_run_duration_seconds_count")
    );

    // One catalog: every served metric and label is in it, and a closed label has only its listed values.
    check_one_catalog(&metrics);
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert!(
        matches!(exit, WorkerExit::Code(0)),
        "{exit:?}: {}",
        scenario.workers.get(worker).log_tail()
    );
    assert_eq!(
        scenario
            .workers
            .get(worker)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "w1 left child processes"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_ended_runs_are_counted_by_their_end() {
    let mut scenario = Scenario::start(WORKER, "obs01_ends")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let port = free_port();
    let port_text = port.to_string();
    let selection = Selection {
        program: Program::ObservedMetrics,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[(METRICS_PORT_VARIABLE, &port_text)])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(observed_metrics::definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("the pack gate opens");
    let prices = || Prices {
        batch_id: "obs01m-batch".to_owned(),
        unit_cents: UNIT_PRICE_CENTS,
    };
    let order = |id: &str, items: &[&str], damaged: Option<&str>| {
        order_input(
            Order {
                order_id: id.to_owned(),
                items: items.iter().map(|item| (*item).to_owned()).collect(),
                damaged_item: damaged.map(str::to_owned),
            },
            prices(),
        )
    };

    // A damaged item fails the pack graph, and the order returns its error: two workflow runs end FAILED.
    let failed = match when_range_open(async || {
        app.start(fulfilment::fulfil_order_call(
            Plan::SharedAsync,
            order("damaged", &["a", "b"], Some("b")),
        ))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start the damaged order: {other:?}"),
    };
    let failed_end = wait_for_end(&app, &failed, STEP_BOUND).await;
    assert!(
        matches!(failed_end, Err(WaitError::Failed(_))),
        "{failed_end:?}"
    );

    // The second order is cancelled while it waits for its approval: its pack graph has completed, so only the order
    // itself ends CANCELLED.
    let waiting = match app
        .start(fulfilment::fulfil_order_call(
            Plan::SharedAsync,
            order("cancelled", &["a"], None),
        ))
        .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start the cancelled order: {other:?}"),
    };
    wait_until(
        async || {
            invariants::steps(&app, &waiting)
                .await
                .iter()
                .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
                .then_some(())
        },
        STEP_BOUND,
        "the approval wait open",
    )
    .await;
    let cancelled = app
        .cancel(&waiting, RunningSteps::StopRunningSteps, "e10p")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let cancelled_end = wait_for_end(&app, &waiting, STEP_BOUND).await;
    assert!(
        matches!(cancelled_end, Err(WaitError::NotCompleted(_))),
        "{cancelled_end:?}"
    );

    let counted = wait_until(
        async || {
            let parsed = scrape(port)?;
            let ready = metric_total(
                &parsed,
                "perennial_runs_ended_total",
                &[("family", "workflow")],
            ) >= 4.0
                && metric_total(&parsed, "perennial_feed_pending_groups", &[]) == 0.0;
            ready.then_some(parsed)
        },
        STEP_BOUND,
        "the four ended workflow runs counted",
    )
    .await;
    for (end, count) in [("FAILED", 2.0), ("CANCELLED", 1.0), ("COMPLETED", 1.0)] {
        // guarantee: E10p
        assert_eq!(
            metric_total(
                &counted,
                "perennial_runs_ended_total",
                &[("family", "workflow"), ("end", end)]
            ),
            count,
            "ended runs by their end: {end}: {:?}",
            counted.get("perennial_runs_ended_total")
        );
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_the_metrics_count_the_open_waits_the_signals_and_the_end_hooks_of_a_run() {
    let mut scenario = Scenario::start(WORKER, "obs01_receiver")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let port = free_port();
    let port_text = port.to_string();
    let selection = Selection {
        program: Program::ObservedMetrics,
        mode: Mode::Isolated,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[(METRICS_PORT_VARIABLE, &port_text)])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(observed_metrics::receiver_definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );

    let started = when_range_open(async || {
        app.start(observed_metrics::receiver_call(ReceiverIn {
            awaited: "second".to_owned(),
        }))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start obs01_receiver: {other:?}"),
    };
    wait_until(
        async || wait_open(&app, &run).await.then_some(()),
        STEP_BOUND,
        "the wait for a letter open",
    )
    .await;
    // guarantee: E10p
    assert_eq!(open_waits(&web).await, waits_for_first(1.0));

    // No wait of the run takes the first letter; the second one ends the run.
    for match_key in ["first", "second"] {
        let sent = app
            .signal(
                &run,
                LETTER.with_match_key(
                    Letter {
                        text: match_key.to_owned(),
                    },
                    match_key,
                ),
            )
            .await;
        assert!(
            matches!(&sent, SignalOutcome::Signaled(_)),
            "{match_key}: {sent:?}"
        );
    }
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    let taken = ReceiverOut {
        text: "second".to_owned(),
    };
    assert_eq!(end, Ok(taken), "the end of obs01_receiver");

    // The run and the task run of its end hook.
    wait_until(
        async || {
            let parsed = scrape(port)?;
            let ready = metric_total(&parsed, "perennial_runs_ended_total", &[]) >= 2.0
                && metric_total(&parsed, "perennial_feed_pending_groups", &[]) == 0.0;
            ready.then_some(())
        },
        STEP_BOUND,
        "the metrics counters of the run and its end hook",
    )
    .await;
    let metrics = scrape(port).expect("the metrics of the worker");
    for (name, label, expected) in [
        (
            "perennial_workflow_signals_total",
            ("outcome", "CONSUMED"),
            1.0,
        ),
        (
            "perennial_workflow_signals_total",
            ("outcome", "NOT_CONSUMED_AT_END"),
            1.0,
        ),
        (
            "perennial_workflow_hooks_started_total",
            ("family", "task"),
            1.0,
        ),
        (
            "perennial_workflow_hooks_started_total",
            ("family", "workflow"),
            0.0,
        ),
    ] {
        // guarantee: E10p
        assert_eq!(
            metric_total(&metrics, name, &[label]),
            expected,
            "{name} {label:?}: {:?}",
            metrics.get(name)
        );
    }
    // guarantee: E10p
    assert_eq!(
        metric_total(&metrics, "perennial_workflow_hooks_not_started_total", &[]),
        0.0
    );
    wait_until(
        async || (open_waits(&web).await == waits_for_first(0.0)).then_some(()),
        STEP_BOUND,
        "the metrics route giving no open wait of any kind",
    )
    .await;
    // guarantee: E10p
    assert_eq!(open_waits(&web).await, waits_for_first(0.0));

    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert!(
        matches!(exit, WorkerExit::Code(0)),
        "{exit:?}: {}",
        scenario.workers.get(worker).log_tail()
    );
    assert_eq!(
        scenario
            .workers
            .get(worker)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "w1 left child processes"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
