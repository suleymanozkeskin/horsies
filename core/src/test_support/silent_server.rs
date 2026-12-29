//! Two hosts that give no answer: a server that accepts a connection and stays
//! silent, so a connect or a LISTEN on its URL hangs until the bound of the client;
//! and a host whose network drops each request to connect.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use tokio::net::{TcpListener, TcpSocket, TcpStream};

/// The server; it ends when it drops.
pub(crate) struct SilentServer {
    socket: TcpListener,
}

impl SilentServer {
    /// Binds a free local port.
    pub(crate) async fn start() -> Self {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind a local port");
        Self { socket }
    }

    /// The URL of a database on this server.
    pub(crate) fn url(&self) -> String {
        let address = self.socket.local_addr().expect("the bound address");
        format!("postgresql://user:pw@{address}/db")
    }

    /// Waits until a client connects. The connection stays open, with no
    /// answer to the client, until the stream drops.
    pub(crate) async fn client_connected(&self) -> TcpStream {
        let (stream, _client) = self.socket.accept().await.expect("accept a client");
        stream
    }
}

/// The time after which a request to connect to a local port counts as dropped: a
/// port that takes requests answers within a millisecond.
const DROPPED_AFTER: Duration = Duration::from_millis(500);

/// The connections that [`LostHost`] lets wait to be accepted. Linux takes one more.
const WAITING_CONNECTIONS: u32 = 1;

/// A host that is lost without a word: it drops each request to connect, because its
/// queue of connections is full and nobody accepts one. It ends when it drops.
pub(crate) struct LostHost {
    address: SocketAddr,
    _socket: TcpListener,
    _waiting: Vec<TcpStream>,
}

impl LostHost {
    /// Binds a free local port and fills its queue.
    ///
    /// # Panics
    ///
    /// When the port still takes connections with a full queue: the fault of the
    /// test did not happen.
    pub(crate) async fn start() -> Self {
        let socket = TcpSocket::new_v4().expect("a socket");
        socket
            .bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .expect("bind a local port");
        let socket = socket.listen(WAITING_CONNECTIONS).expect("listen");
        let address = socket.local_addr().expect("the bound address");
        let mut waiting = Vec::new();
        for _ in 0..=WAITING_CONNECTIONS + 1 {
            match tokio::time::timeout(DROPPED_AFTER, TcpStream::connect(address)).await {
                Ok(connected) => waiting.push(connected.expect("a place in the queue")),
                Err(_dropped) => {
                    return Self {
                        address,
                        _socket: socket,
                        _waiting: waiting,
                    }
                }
            }
        }
        panic!("{address} takes connections with a full queue")
    }

    /// `url` with this host before its own host, and `connect_timeout` seconds for
    /// each of the two.
    pub(crate) fn before_the_host_of(&self, url: &str, connect_timeout: u32) -> String {
        let (user, rest) = url.split_once('@').expect("a URL with a user");
        let separator = if rest.contains('?') { '&' } else { '?' };
        let address = self.address;
        format!("{user}@{address},{rest}{separator}connect_timeout={connect_timeout}")
    }
}
