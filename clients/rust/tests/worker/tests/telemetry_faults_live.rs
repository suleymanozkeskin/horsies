//! Telemetry faults on live Rust workers: a busy metrics port, a slow scrape client, an absent trace collector, and a
//! trace collector that never answers. Tasks complete and the worker stops within the bound in every case.

use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use perennial::{Task, TelemetryState, WorkerEntry, WorkerFacts};
use perennial_test_support::poll;
use perennial_test_support::process::StopEnd;
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{Instance, METRICS_PORT_ENV, OTLP_ENDPOINT_ENV, Profile};
use perennial_test_worker::tasks::second_set::QuickIsolated;
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);
const SNAPSHOT_WAIT: Duration = Duration::from_secs(90);
const SERVING_WAIT: Duration = Duration::from_secs(60);
const STOP_BOUND: Duration = Duration::from_secs(25);
const ENDPOINT_MAX_CONNECTIONS: usize = 16;
const ENDPOINT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

fn free_port() -> u16 {
    let listener =
        TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a free port");
    listener.local_addr().expect("the bound address").port()
}

/// Listening sockets on one port of 127.0.0.1 and ::1: localhost resolves to either address.
fn hold_localhost_port() -> (u16, Vec<TcpListener>) {
    for _ in 0..50 {
        let v4 = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .expect("bind 127.0.0.1 on a free port");
        let port = v4.local_addr().expect("the bound v4 address").port();
        match TcpListener::bind(SocketAddr::from((Ipv6Addr::LOCALHOST, port))) {
            Ok(v6) => return (port, vec![v4, v6]),
            Err(_) => drop(v4),
        }
    }
    panic!("no port is free on both 127.0.0.1 and ::1");
}

async fn run_quick(suite: &Suite, input: i64) -> i64 {
    let sent = suite
        .app
        .send(QuickIsolated::call(input))
        .await
        .must("send e2e_quick_isolated");
    succeeded(&suite.app, &sent.run, RESULT_WAIT).await
}

async fn facts_until(
    suite: &Suite,
    condition: impl Fn(&WorkerFacts) -> bool,
    limit: Duration,
) -> WorkerFacts {
    poll::poll_until(
        limit,
        "a worker snapshot with the expected telemetry state",
        async || {
            let report = suite.app.ops().health().await.ok()?;
            report.workers.into_iter().find_map(|entry| match entry {
                WorkerEntry::Reported(facts) if condition(&facts) => Some(facts),
                WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
            })
        },
    )
    .await
}

fn http_get(port: u16, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(("localhost", port))
        .map_err(|error| format!("connect metrics endpoint: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|error| format!("set read timeout: {error}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(|error| format!("set write timeout: {error}"))?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|error| format!("write the request: {error}"))?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|error| format!("read the answer: {error}"))?;
    let text = String::from_utf8_lossy(&response).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("no status line in the answer: {text:?}"))?;
    Ok((status, text))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerEnd {
    Closed,
    SentData,
    Silent,
}

fn server_end_of(stream: &mut TcpStream, wait: Duration) -> ServerEnd {
    let _set = stream.set_read_timeout(Some(wait));
    let mut byte = [0_u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) => return ServerEnd::Closed,
            Ok(_) => return ServerEnd::SentData,
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return ServerEnd::Silent;
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => return ServerEnd::Closed,
        }
    }
}

fn open_connection(port: u16) -> TcpStream {
    TcpStream::connect(("localhost", port)).expect("connect to the metrics endpoint")
}

async fn assert_clean_stop(
    worker: &mut perennial_test_support::process::TestProcess,
    subject: &str,
) {
    let started = Instant::now();
    let stop = worker.stop().await;
    let elapsed = started.elapsed();
    match stop {
        StopEnd::Exited(status) | StopEnd::AlreadyExited(status) => {
            assert_eq!(
                status.code(),
                Some(0),
                "{subject}: the worker did not exit with code 0: {}",
                worker.report()
            );
        }
        StopEnd::KilledAfterStopWait(status) => {
            panic!(
                "{subject}: the worker did not stop within the bound: {status:?}\n{}",
                worker.report()
            );
        }
    }
    assert!(
        elapsed <= STOP_BOUND,
        "{subject}: the worker stopped after {elapsed:?}, past the bound of {STOP_BOUND:?}"
    );
}

/// A TCP collector that accepts every connection and never writes an answer.
struct SilentCollector {
    port: u16,
    accepted: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    connections: Arc<Mutex<Vec<TcpStream>>>,
}

impl SilentCollector {
    fn start() -> SilentCollector {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .expect("bind a collector");
        let port = listener.local_addr().expect("the collector address").port();
        listener
            .set_nonblocking(true)
            .expect("make the collector listener non-blocking");
        let accepted = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let connections: Arc<Mutex<Vec<TcpStream>>> = Arc::default();
        let thread_accepted = Arc::clone(&accepted);
        let thread_stop = Arc::clone(&stop);
        let thread_connections = Arc::clone(&connections);
        let thread = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _peer)) => {
                        let _counted = thread_accepted.fetch_add(1, Ordering::Relaxed);
                        let mut held = thread_connections
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        held.push(stream);
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => break,
                }
            }
        });
        SilentCollector {
            port,
            accepted,
            stop,
            thread: Some(thread),
            connections,
        }
    }

    fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _joined = thread.join();
        }
        let mut held = self
            .connections
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        held.clear();
    }
}

impl Drop for SilentCollector {
    fn drop(&mut self) {
        self.stop();
    }
}

#[tokio::test]
#[serial]
async fn a_busy_metrics_port_leaves_the_worker_running_tasks_and_the_endpoint_serves_once_the_port_is_free()
 {
    let suite = Suite::start(BIN, Instance::Default).await;
    let (port, holders) = hold_localhost_port();
    let port_text = port.to_string();
    let extra = [(METRICS_PORT_ENV, port_text.as_str())];
    let _worker = suite.worker_with_env(Profile::SplitAll1x4, &extra).await;

    assert_eq!(run_quick(&suite, 1).await, 2);
    let down = facts_until(
        &suite,
        |facts| facts.telemetry_state == TelemetryState::Down,
        SNAPSHOT_WAIT,
    )
    .await;
    drop(holders);
    assert_eq!(run_quick(&suite, 2).await, 3);
    let serving = facts_until(
        &suite,
        |facts| facts.telemetry_state == TelemetryState::Serving,
        SERVING_WAIT,
    )
    .await;
    let (status, body) = http_get(port, "/metrics").expect("read the metrics endpoint");

    assert_eq!(down.telemetry_state, TelemetryState::Down);
    assert_eq!(serving.telemetry_state, TelemetryState::Serving);
    assert_eq!(status, 200, "body={body}");
    assert!(body.contains("perennial_"), "body={body}");
}

#[tokio::test]
#[serial]
async fn a_slow_scrape_client_holds_the_endpoint_without_stopping_tasks_and_every_bound_holds() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let port = free_port();
    let port_text = port.to_string();
    let extra = [(METRICS_PORT_ENV, port_text.as_str())];
    let _worker = suite.worker_with_env(Profile::SplitAll1x4, &extra).await;

    let _serving = facts_until(
        &suite,
        |facts| facts.telemetry_state == TelemetryState::Serving,
        SERVING_WAIT,
    )
    .await;
    let mut held: Vec<TcpStream> = (0..ENDPOINT_MAX_CONNECTIONS)
        .map(|_| open_connection(port))
        .collect();
    let mut over = open_connection(port);
    let over_closed = server_end_of(&mut over, Duration::from_secs(3));
    drop(over);
    assert_eq!(
        over_closed,
        ServerEnd::Closed,
        "a connection over the bound was not closed at once"
    );

    assert_eq!(run_quick(&suite, 1).await, 2);
    let started = Instant::now();
    for stream in &mut held {
        let end = server_end_of(stream, ENDPOINT_REQUEST_TIMEOUT + Duration::from_secs(6));
        assert_eq!(
            end,
            ServerEnd::Closed,
            "a held connection was not closed by the server"
        );
    }
    let closed_after = started.elapsed();
    drop(held);

    let (status, body) = http_get(port, "/metrics").expect("read the metrics endpoint");
    assert_eq!(status, 200, "body={body}");
    assert!(body.contains("perennial_"), "body={body}");
    assert_eq!(run_quick(&suite, 2).await, 3);
    assert!(
        closed_after <= ENDPOINT_REQUEST_TIMEOUT + Duration::from_secs(6),
        "the held connections closed after {closed_after:?}"
    );
}

#[tokio::test]
#[serial]
async fn tasks_complete_and_the_worker_stops_in_time_when_the_trace_collector_is_absent() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let endpoint = format!("http://127.0.0.1:{}/v1/traces", free_port());
    let extra = [(OTLP_ENDPOINT_ENV, endpoint.as_str())];
    let mut worker = suite.worker_with_env(Profile::SplitAll1x4, &extra).await;

    let mut outs = Vec::new();
    for input in 0..3 {
        outs.push(run_quick(&suite, input).await);
    }
    assert_clean_stop(&mut worker, "the absent collector worker").await;
    assert_eq!(outs, vec![1, 2, 3]);
}

#[tokio::test]
#[serial]
async fn tasks_complete_and_the_worker_stops_in_time_when_the_trace_collector_never_answers() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let mut collector = SilentCollector::start();
    let endpoint = format!("http://127.0.0.1:{}/v1/traces", collector.port);
    let extra = [(OTLP_ENDPOINT_ENV, endpoint.as_str())];
    let mut worker = suite.worker_with_env(Profile::SplitAll1x4, &extra).await;

    let mut outs = Vec::new();
    for input in 0..3 {
        outs.push(run_quick(&suite, input).await);
    }
    poll::poll_until(
        Duration::from_secs(15),
        "the exporter connects to the hung collector",
        async || (collector.accepted.load(Ordering::Relaxed) > 0).then_some(()),
    )
    .await;
    assert_clean_stop(&mut worker, "the hung collector worker").await;
    collector.stop();
    assert_eq!(outs, vec![1, 2, 3]);
}
