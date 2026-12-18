//! A worker with an OTLP trace endpoint sends a span for an attempt that it ended: an isolated task killed at its
//! timeout.

use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use horsies::{Client, Config, Database, SendOutcome, Task, WaitError};
use horsies_ended_spans_tests::{HoldUntilTimeout, definitions};
use horsies_program_test_support::live::LiveApp;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const WORKER_BINARY: &str = env!("CARGO_BIN_EXE_span-worker");
const RUN_WAIT: Duration = Duration::from_secs(30);
const SPAN_WAIT: Duration = Duration::from_secs(20);
const SPAN_POLL: Duration = Duration::from_millis(200);

/// Everything that the collector read, as bytes: the bodies of the requests that the worker sent.
type Received = Arc<Mutex<Vec<u8>>>;

/// A local HTTP collector. It answers each complete request with 200 and keeps the bytes of all requests. Returns the
/// endpoint URL and the received bytes.
fn start_collector() -> TestResult<(String, Received)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    let received: Received = Arc::default();
    let store = Arc::clone(&received);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let store = Arc::clone(&store);
            std::thread::spawn(move || serve_connection(stream, &store));
        }
    });
    Ok((format!("http://127.0.0.1:{port}/v1/traces"), received))
}

fn serve_connection(mut stream: TcpStream, store: &Received) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        pending.extend_from_slice(&chunk[..read]);
        if let Ok(mut bytes) = store.lock() {
            bytes.extend_from_slice(&chunk[..read]);
        }
        while let Some(length) = complete_request_length(&pending) {
            pending.drain(..length);
            let reply = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n";
            if stream.write_all(reply).is_err() {
                return;
            }
        }
    }
}

/// The length of the first request in `bytes` when it is complete.
fn complete_request_length(bytes: &[u8]) -> Option<usize> {
    let header_end = bytes.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
    let head = String::from_utf8_lossy(&bytes[..header_end]).to_ascii_lowercase();
    let body_length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    (bytes.len() >= header_end + body_length).then_some(header_end + body_length)
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_an_endpoint_sends_a_span_for_an_attempt_it_ended() -> TestResult {
    let (endpoint, received) = start_collector()?;
    let live = LiveApp::start(
        Path::new(WORKER_BINARY),
        &[("OTLP_TRACE_ENDPOINT", endpoint.as_str())],
        "ended_spans",
        |url| Client::create(definitions(), Config::new(Database::new(url))),
    )
    .await?;

    let sent = match live.app.send(HoldUntilTimeout::call(())).await {
        SendOutcome::Sent(sent) => sent,
        SendOutcome::NotSent(reason) => return Err(reason.into()),
        SendOutcome::MaybeSent(maybe) => {
            return Err(format!("the send is not confirmed: {}", maybe.reason).into());
        }
    };
    match live.app.wait(&sent.run, RUN_WAIT).await {
        Err(WaitError::NotCompleted(failure)) => assert!(
            failure.reason.to_string().starts_with("TASK_TIMEOUT"),
            "{}",
            failure.reason
        ),
        other => return Err(format!("the run did not end at its timeout: {other:?}").into()),
    }

    let deadline = Instant::now() + SPAN_WAIT;
    loop {
        let bytes = received
            .lock()
            .map_err(|_poisoned| "the collector store is poisoned")?
            .clone();
        if contains(&bytes, HoldUntilTimeout::NAME.as_bytes()) && contains(&bytes, b"TASK_TIMEOUT")
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "no span for the killed attempt reached the collector: {} bytes",
                bytes.len()
            )
            .into());
        }
        tokio::time::sleep(SPAN_POLL).await;
    }
    live.stop().await?;
    Ok(())
}
