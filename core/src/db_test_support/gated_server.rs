//! A TCP gate in front of a database of the test server: while it is closed,
//! each new connection ends at once with no answer (a database that cannot be
//! reached); once it is open, it carries the bytes both ways. A gate that closes
//! again ends the connections that it carries.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

/// The gate; it ends, with its connections, when it drops.
pub(crate) struct GatedServer {
    address: SocketAddr,
    open: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
    /// Ends the connections that the gate carries now; a closed gate takes a
    /// new one for the connections after its next opening.
    carried: Arc<Mutex<CancellationToken>>,
    stop: CancellationToken,
}

impl GatedServer {
    /// A closed gate to the server of `database_url`, on a free local port.
    pub(crate) async fn closed(database_url: &str) -> Self {
        let (_scheme_and_user, rest) = database_url.split_once('@').expect("a URL with a user");
        let upstream = rest
            .split(['/', '?'])
            .next()
            .expect("an authority")
            .to_owned();
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind the gate");
        let stop = CancellationToken::new();
        let gate = Self {
            address: socket.local_addr().expect("the address of the gate"),
            open: Arc::new(AtomicBool::new(false)),
            refused: Arc::new(AtomicUsize::new(0)),
            carried: Arc::new(Mutex::new(stop.child_token())),
            stop,
        };
        let (open, refused) = (Arc::clone(&gate.open), Arc::clone(&gate.refused));
        let (carried, stop) = (Arc::clone(&gate.carried), gate.stop.clone());
        let _accepting = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    () = stop.cancelled() => return,
                    accepted = socket.accept() => accepted,
                };
                let Ok((client, _peer)) = accepted else {
                    return;
                };
                // Taken before the look at `open`: a close after the look cancels it.
                let ending = current(&carried).clone();
                if !open.load(Ordering::Acquire) {
                    refused.fetch_add(1, Ordering::AcqRel);
                    continue;
                }
                let _carrying = tokio::spawn(carry(client, upstream.clone(), ending));
            }
        });
        gate
    }

    /// `database_url` through the gate.
    pub(crate) fn url_for(&self, database_url: &str) -> String {
        crate::db_test_support::databases::proxied_url(database_url, self.address)
    }

    /// Lets every later connection through.
    pub(crate) fn open(&self) {
        self.open.store(true, Ordering::Release);
    }

    /// Refuses every later connection, and ends the ones that the gate carries.
    pub(crate) fn close(&self) {
        self.open.store(false, Ordering::Release);
        let mut carried = current(&self.carried);
        carried.cancel();
        *carried = self.stop.child_token();
    }

    /// The connections that ended at the closed gate.
    pub(crate) fn refused(&self) -> usize {
        self.refused.load(Ordering::Acquire)
    }
}

impl Drop for GatedServer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// The token of the connections that the gate carries now. The lock is held for
/// no wait, and a panic leaves the token whole.
fn current(carried: &Mutex<CancellationToken>) -> std::sync::MutexGuard<'_, CancellationToken> {
    carried.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Carries the bytes of `client` to `upstream` and back until one side ends or
/// the gate drops.
async fn carry(mut client: TcpStream, upstream: String, stop: CancellationToken) {
    let Ok(mut server) = TcpStream::connect(upstream).await else {
        return;
    };
    tokio::select! {
        () = stop.cancelled() => {}
        _ended = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
    }
}
