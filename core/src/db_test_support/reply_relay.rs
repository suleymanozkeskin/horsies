//! A TCP relay between a client and PostgreSQL that can hold the answers of
//! the server, for the tests of two statements that are written together.
//!
//! - What the client writes goes to the server at once.
//! - What the server writes goes to the client message by message, as
//!   [`Passing`] says: every message, or the messages up to a count of
//!   `ReadyForQuery`. The relay holds every later message until a test lets
//!   it pass.
//! - So a test can see what the server did before the client read an answer,
//!   and it can keep one answer from a client for ever.
//!
//! The relay reads plaintext protocol frames: its URL has `sslmode=disable`
//! ([`proxied_url`]).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use crate::db_test_support::databases::proxied_url;

/// The type byte of `ReadyForQuery`, the last message of each answer.
const READY_FOR_QUERY: u8 = b'Z';

/// The bytes before the body of a backend message: its type and its length.
const FRAME_HEAD: usize = 5;

/// The bytes that one read of the relay takes from the server. Test tuning: a
/// larger value moves the same bytes in fewer reads.
const READ_BYTES: usize = 8 * 1024;

/// Which messages of the server the relay lets pass to its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Passing {
    /// Every message.
    Every,
    /// The messages up to this many `ReadyForQuery`, over all connections of
    /// the relay. At zero the relay holds every message.
    UpToReadyForQuery(u32),
}

struct Gate {
    passing: Mutex<Passing>,
    changed: Notify,
}

impl Gate {
    /// Waits until the next message may pass, and counts it when it ends an
    /// answer.
    async fn let_pass(&self, message_type: u8) {
        loop {
            let waits = self.changed.notified();
            {
                let mut passing = self.passing.lock().unwrap_or_else(PoisonError::into_inner);
                match (*passing, message_type) {
                    (Passing::Every, _) => return,
                    (Passing::UpToReadyForQuery(0), _) => {}
                    (Passing::UpToReadyForQuery(left), READY_FOR_QUERY) => {
                        *passing = Passing::UpToReadyForQuery(left - 1);
                        return;
                    }
                    (Passing::UpToReadyForQuery(_), _) => return,
                }
            }
            waits.await;
        }
    }
}

/// A running relay. Its drop ends it.
pub(crate) struct ReplyRelay {
    address: SocketAddr,
    gate: Arc<Gate>,
    accepts: AbortHandle,
}

impl ReplyRelay {
    /// Starts a relay to the server of `url`, which lets every message pass.
    ///
    /// # Panics
    ///
    /// When `url` names no server address, or the relay cannot listen: the
    /// test cannot run.
    pub(crate) async fn start(url: &str) -> Self {
        let (_scheme_and_user, rest) = url.split_once('@').expect("a test URL with a user");
        let upstream = rest
            .split(['/', '?'])
            .next()
            .expect("a test URL with an address")
            .to_owned();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the relay");
        let address = listener.local_addr().expect("the address of the relay");
        let gate = Arc::new(Gate {
            passing: Mutex::new(Passing::Every),
            changed: Notify::new(),
        });
        let accepts = tokio::spawn(accept(listener, upstream, Arc::clone(&gate))).abort_handle();
        Self {
            address,
            gate,
            accepts,
        }
    }

    /// `url` with the address of this relay in the place of the server.
    pub(crate) fn url_through(&self, url: &str) -> String {
        proxied_url(url, self.address)
    }

    /// From now on the relay lets the messages of the server pass as
    /// `passing` says.
    pub(crate) fn pass(&self, passing: Passing) {
        *self
            .gate
            .passing
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = passing;
        self.gate.changed.notify_waiters();
    }
}

impl Drop for ReplyRelay {
    fn drop(&mut self) {
        self.accepts.abort();
    }
}

/// Takes the connections of the clients until the relay ends. Each connection
/// has two tasks, which end when one of its sockets closes.
async fn accept(listener: TcpListener, upstream: String, gate: Arc<Gate>) {
    while let Ok((client, _from)) = listener.accept().await {
        let Ok(server) = TcpStream::connect(&upstream).await else {
            continue;
        };
        let (from_client, to_client) = client.into_split();
        let (from_server, to_server) = server.into_split();
        drop(tokio::spawn(forward(from_client, to_server)));
        drop(tokio::spawn(forward_gated(
            from_server,
            to_client,
            Arc::clone(&gate),
        )));
    }
}

/// Copies what the client writes to the server, until one socket closes.
async fn forward(mut from_client: OwnedReadHalf, mut to_server: OwnedWriteHalf) {
    let _copied = tokio::io::copy(&mut from_client, &mut to_server).await;
    let _closed = to_server.shutdown().await;
}

/// Copies the messages of the server to the client, each one when the gate
/// lets it pass, until one socket closes. A message goes to the client whole.
async fn forward_gated(
    mut from_server: OwnedReadHalf,
    mut to_client: OwnedWriteHalf,
    gate: Arc<Gate>,
) {
    let mut held: Vec<u8> = Vec::new();
    let mut read = vec![0_u8; READ_BYTES];
    loop {
        while let Some(length) = whole_message(&held) {
            gate.let_pass(held[0]).await;
            if to_client.write_all(&held[..length]).await.is_err() {
                return;
            }
            drop(held.drain(..length));
        }
        match from_server.read(&mut read).await {
            Ok(0) | Err(_) => break,
            Ok(count) => held.extend_from_slice(&read[..count]),
        }
    }
    let _closed = to_client.shutdown().await;
}

/// The length of the first message in `bytes`, with its head, when the whole
/// message is there. Pure.
fn whole_message(bytes: &[u8]) -> Option<usize> {
    let head = bytes.get(..FRAME_HEAD)?;
    let body = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
    let length = 1 + usize::try_from(body).ok()?;
    (bytes.len() >= length).then_some(length)
}

#[cfg(test)]
mod tests {
    use super::whole_message;

    #[test]
    fn a_message_is_whole_when_its_type_its_length_and_its_body_are_there() {
        let ready = [b'Z', 0, 0, 0, 5, b'I'];
        assert_eq!(whole_message(&ready), Some(6));
        assert_eq!(whole_message(&ready[..5]), None);
        assert_eq!(whole_message(&ready[..3]), None);
        let two = [ready.as_slice(), ready.as_slice()].concat();
        assert_eq!(whole_message(&two), Some(6));
    }
}
