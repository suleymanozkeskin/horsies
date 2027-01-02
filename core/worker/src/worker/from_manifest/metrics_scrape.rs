//! Test helpers that read the metrics endpoint of a served worker: a free
//! loopback port and a plain `GET`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use std::net::Ipv4Addr;
#[cfg(feature = "metrics-endpoint")]
use std::net::TcpListener;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A free loopback port: bound and released.
#[cfg(feature = "metrics-endpoint")]
pub(super) fn free_port() -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
    listener.local_addr().expect("a local address").port()
}

/// The answer of `GET path`: its head in lower case, and its body.
pub(super) async fn get(port: u16, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("the endpoint accepts");
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("the request is written");
    let mut text = String::new();
    let _read = stream
        .read_to_string(&mut text)
        .await
        .expect("the answer is read");
    match text.split_once("\r\n\r\n") {
        Some((head, body)) => (head.to_ascii_lowercase(), body.to_owned()),
        None => panic!("an HTTP answer has a head and a body: {text:?}"),
    }
}
