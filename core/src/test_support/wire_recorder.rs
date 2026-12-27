//! A relay between a client and its server that records the messages of the
//! PostgreSQL protocol, in their order: which text went out as one message, and
//! how often the server said that it is ready for the next one.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// One recorded message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WireMessage {
    /// A `Query` of the client: one message of the simple query protocol, with its
    /// whole text.
    SimpleQuery(String),
    /// A `Sync` of the client: the end of one extended query.
    Sync,
    /// A `ReadyForQuery` of the server.
    ReadyForQuery,
}

type Recorded = Arc<Mutex<Vec<WireMessage>>>;

/// The side that sends the messages of one direction.
#[derive(Debug, Clone, Copy)]
enum Sender {
    Client,
    Server,
}

/// The relay; it ends when it drops. The client connects without TLS.
pub(crate) struct WireRecorder {
    address: SocketAddr,
    recorded: Recorded,
    accepts: JoinHandle<()>,
}

impl WireRecorder {
    /// Relays each connection on a free local port to the server at `upstream`.
    pub(crate) async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind a local port");
        let address = listener.local_addr().expect("the bound address");
        let recorded = Recorded::default();
        let of_the_connections = Arc::clone(&recorded);
        let accepts = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(upstream)
                    .await
                    .expect("the relay reaches the server");
                relay(client, server, &of_the_connections);
            }
        });
        Self {
            address,
            recorded,
            accepts,
        }
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    /// Takes the messages since the last call. A message is recorded before the relay
    /// passes it on, so a client that has its answer finds each message of it here.
    pub(crate) fn take(&self) -> Vec<WireMessage> {
        std::mem::take(&mut *self.recorded.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Drop for WireRecorder {
    fn drop(&mut self) {
        self.accepts.abort();
    }
}

/// Relays both directions of one connection until one side closes it.
fn relay(client: TcpStream, server: TcpStream, recorded: &Recorded) {
    for side in [&client, &server] {
        side.set_nodelay(true).expect("send each message at once");
    }
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    let of_the_client = Arc::clone(recorded);
    let of_the_server = Arc::clone(recorded);
    let _client_side = tokio::spawn(async move {
        pass_on(Sender::Client, from_client, to_server, &of_the_client).await
    });
    let _server_side = tokio::spawn(async move {
        pass_on(Sender::Server, from_server, to_client, &of_the_server).await
    });
}

/// Records and passes on each message from `source` to `target`. Ends with the error of
/// the side that closed first.
async fn pass_on(
    sender: Sender,
    mut source: impl AsyncRead + Unpin,
    mut target: impl AsyncWrite + Unpin,
    recorded: &Recorded,
) -> std::io::Result<()> {
    if let Sender::Client = sender {
        // The startup message, or a cancel request, has a length and no type.
        let startup = read_body(&mut source).await?;
        target.write_all(&startup).await?;
    }
    loop {
        let kind = source.read_u8().await?;
        let body = read_body(&mut source).await?;
        if let Some(message) = message_of(sender, kind, &body) {
            recorded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(message);
        }
        // One write: the type alone in a packet would make each message wait for the
        // delayed acknowledgement of the other side.
        let mut message = Vec::with_capacity(1 + body.len());
        message.push(kind);
        message.extend_from_slice(&body);
        target.write_all(&message).await?;
    }
}

/// The length field of a message, which counts itself, and the bytes after it.
async fn read_body(source: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    let length = source.read_u32().await?;
    let mut body = length.to_be_bytes().to_vec();
    let end = usize::try_from(length).expect("a length of 32 bits fits a usize");
    body.resize(end, 0);
    source.read_exact(&mut body[4..]).await?;
    Ok(body)
}

/// What the relay records of a message of type `kind`. Pure.
fn message_of(sender: Sender, kind: u8, body: &[u8]) -> Option<WireMessage> {
    match (sender, kind) {
        (Sender::Client, b'Q') => {
            let text = body[4..].strip_suffix(&[0]).unwrap_or(&body[4..]);
            Some(WireMessage::SimpleQuery(
                String::from_utf8_lossy(text).into_owned(),
            ))
        }
        (Sender::Client, b'S') => Some(WireMessage::Sync),
        (Sender::Server, b'Z') => Some(WireMessage::ReadyForQuery),
        (Sender::Client | Sender::Server, _) => None,
    }
}
