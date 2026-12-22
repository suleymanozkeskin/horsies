//! A server that accepts a connection and never answers: a connect or a LISTEN
//! on its URL hangs until the bound of the client.

use std::net::Ipv4Addr;

use tokio::net::{TcpListener, TcpStream};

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
