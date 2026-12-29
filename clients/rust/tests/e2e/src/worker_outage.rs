//! A database outage of one worker, while every other client keeps its connections.
//!
//! [`crate::flt_helpers::DatabaseOutage`] is the outage of the whole database: no worker is left to recover another
//! one. Here the worker under test reaches the database through a TCP forwarder of the scenario, and the scenario cuts
//! the forwarder.
//!
//! The forwarder can also watch for one call of a SQL function that the worker sends alone, and begin the outage with
//! the answer to it: the call is committed, and the worker cannot know it.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio_postgres::Config;
use tokio_postgres::config::Host;

use crate::harness::wait_until;

const FORWARDER_HOST: &str = "127.0.0.1";
/// The port of a PostgreSQL URL that names none (the libpq default).
const POSTGRES_PORT: u16 = 5432;
/// How long the open connections may take to end when the outage begins: each only closes local sockets.
const CUT_BOUND: Duration = Duration::from_secs(10);
/// More connections than one worker opens. A connection holds one permit, so the outage waits for all of them.
const CONNECTIONS: u32 = 4096;

/// The most bytes that one read forwards. It changes no result: a longer message takes more reads.
const READ_BYTES: usize = 65_536;
/// The message of PostgreSQL that a call which gives one row is complete (type, length, text). It is not committed yet.
const CALL_COMPLETE: &[u8] = b"C\x00\x00\x00\x0dSELECT 1\x00";
/// The next message of PostgreSQL after a statement that was sent alone: its transaction is committed, and none is
/// open. After a statement inside a transaction the last byte is `T`.
const READY_WITH_NO_TRANSACTION: &[u8] = b"Z\x00\x00\x00\x05I";

/// What the worker gets of the answer to a watched commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitAnswer {
    Forwarded,
    /// The outage begins with the answer, before the worker gets it.
    Lost,
}

/// The next call of one SQL function that the worker sends alone, so that the call commits by itself.
#[derive(Debug, Clone)]
pub struct WatchedCommit {
    function: String,
    answer: CommitAnswer,
    answered: Arc<AtomicBool>,
}

impl WatchedCommit {
    /// True once the database answered: the transaction is committed, and each later read sees what it wrote.
    fn is_answered(&self) -> bool {
        self.answered.load(Ordering::SeqCst)
    }

    /// Wait until the database answered.
    pub async fn wait(&self, bound: Duration) {
        wait_until(
            async || self.is_answered().then_some(()),
            bound,
            &format!("the committed call of {} by the worker", self.function),
        )
        .await;
    }
}

type Watched = Arc<Mutex<Option<WatchedCommit>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
    Forwards,
    Cut,
}

/// Forwards each connection to `url` to the database, until [`WorkerOutage::begin`]; from then to
/// [`WorkerOutage::end`] it ends every connection and each new one at once. Only the worker that the scenario starts
/// with `url` uses it. The forwarder keeps its port during the outage; it ends when this value drops.
pub struct WorkerOutage {
    url: String,
    link: Arc<watch::Sender<Link>>,
    watched: Watched,
    open: Arc<Semaphore>,
    accepting: JoinHandle<()>,
}

impl WorkerOutage {
    pub async fn create(database_url: &str) -> WorkerOutage {
        let database = address_of(database_url);
        let listener = TcpListener::bind((FORWARDER_HOST, 0))
            .await
            .expect("a port for the forwarder");
        let port = listener.local_addr().expect("the forwarder port").port();
        let link = Arc::new(watch::Sender::new(Link::Forwards));
        let watched: Watched = Arc::default();
        let open = Arc::new(Semaphore::new(CONNECTIONS as usize));
        let accepting = tokio::spawn(accept(
            listener,
            database,
            Arc::clone(&link),
            Arc::clone(&watched),
            Arc::clone(&open),
        ));
        WorkerOutage {
            url: with_address(database_url, &format!("{FORWARDER_HOST}:{port}")),
            link,
            watched,
            open,
            accepting,
        }
    }

    /// The database URL for the worker under test.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// End every connection of the worker and refuse new ones.
    pub async fn begin(&self) {
        let _before = self.link.send_replace(Link::Cut);
        let all_ended = tokio::time::timeout(CUT_BOUND, self.open.acquire_many(CONNECTIONS)).await;
        assert!(
            matches!(all_ended, Ok(Ok(_))),
            "a connection of the worker stayed open in its outage"
        );
    }

    /// Watch for the next commit of the worker after a call of the SQL function `function`; it replaces an open watch.
    ///
    /// Only a connection that starts after this call watches: a connection sends the text of a statement once, at its
    /// first use, so an older one may never send it again.
    pub fn watch_commit(&self, function: &str, answer: CommitAnswer) -> WatchedCommit {
        let commit = WatchedCommit {
            function: function.to_owned(),
            answer,
            answered: Arc::default(),
        };
        *self.watched.lock().unwrap_or_else(PoisonError::into_inner) = Some(commit.clone());
        commit
    }

    /// Forward new connections again.
    pub fn end(&self) {
        let _before = self.link.send_replace(Link::Forwards);
    }
}

impl Drop for WorkerOutage {
    fn drop(&mut self) {
        self.accepting.abort();
        let _before = self.link.send_replace(Link::Cut);
    }
}

async fn accept(
    listener: TcpListener,
    database: (String, u16),
    link: Arc<watch::Sender<Link>>,
    watched: Watched,
    open: Arc<Semaphore>,
) {
    loop {
        let (from_worker, _peer) = listener.accept().await.expect("accept a connection");
        let _forwarding = tokio::spawn(forward(
            from_worker,
            database.clone(),
            Arc::clone(&link),
            Arc::clone(&watched),
            Arc::clone(&open),
        ));
    }
}

/// Serve one connection of the worker until one side ends it or the outage begins. A dropped socket is closed.
async fn forward(
    from_worker: TcpStream,
    database: (String, u16),
    link: Arc<watch::Sender<Link>>,
    watched: Watched,
    open: Arc<Semaphore>,
) {
    let Ok(_open) = open.try_acquire() else {
        return;
    };
    let mut state = link.subscribe();
    if *state.borrow() == Link::Cut {
        return;
    }
    let Ok(to_database) = TcpStream::connect((database.0.as_str(), database.1)).await else {
        return;
    };
    // What a connection that starts now watches for; `None`: no watch is open.
    let watching = watched
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .filter(|commit| !commit.is_answered());
    let called = AtomicBool::new(false);
    let (worker_read, worker_write) = from_worker.into_split();
    let (database_read, database_write) = to_database.into_split();
    tokio::select! {
        () = forward_requests(worker_read, database_write, watching.as_ref(), &called) => {}
        () = forward_answers(database_read, worker_write, watching.as_ref(), &called, &link) => {}
        () = until_cut(&mut state) => {}
    }
}

/// Forward every byte of the worker. `called` turns true once the worker sent the call of the watched function.
async fn forward_requests(
    mut from_worker: OwnedReadHalf,
    mut to_database: OwnedWriteHalf,
    watching: Option<&WatchedCommit>,
    called: &AtomicBool,
) {
    let mut texts = watching.map(|commit| {
        TextsInOrder::new(vec![format!("perennial.{}(", commit.function).into_bytes()])
    });
    let mut piece = vec![0_u8; READ_BYTES];
    loop {
        let read = match from_worker.read(&mut piece).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if let Some(texts) = &mut texts
            && texts.all_found_with(&piece[..read])
        {
            called.store(true, Ordering::SeqCst);
        }
        if to_database.write_all(&piece[..read]).await.is_err() {
            return;
        }
    }
}

/// Forward every byte of the database, up to an answer that the scenario loses.
async fn forward_answers(
    mut from_database: OwnedReadHalf,
    mut to_worker: OwnedWriteHalf,
    watching: Option<&WatchedCommit>,
    called: &AtomicBool,
    link: &watch::Sender<Link>,
) {
    let mut answer = TextsInOrder::new(vec![
        CALL_COMPLETE.to_vec(),
        READY_WITH_NO_TRANSACTION.to_vec(),
    ]);
    let mut piece = vec![0_u8; READ_BYTES];
    loop {
        let read = match from_database.read(&mut piece).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if let Some(commit) = watching
            && called.load(Ordering::SeqCst)
            && answer.all_found_with(&piece[..read])
        {
            match commit.answer {
                CommitAnswer::Lost => {
                    let _before = link.send_replace(Link::Cut);
                    commit.answered.store(true, Ordering::SeqCst);
                    return;
                }
                CommitAnswer::Forwarded => commit.answered.store(true, Ordering::SeqCst),
            }
        }
        if to_worker.write_all(&piece[..read]).await.is_err() {
            return;
        }
    }
}

/// Finds texts one after the other in a stream that arrives in pieces.
struct TextsInOrder {
    missing: VecDeque<Vec<u8>>,
    unread: Vec<u8>,
}

impl TextsInOrder {
    fn new(texts: Vec<Vec<u8>>) -> TextsInOrder {
        TextsInOrder {
            missing: texts.into(),
            unread: Vec::new(),
        }
    }

    /// Read the next piece of the stream; true once every text was found.
    fn all_found_with(&mut self, piece: &[u8]) -> bool {
        if self.missing.is_empty() {
            return true;
        }
        self.unread.extend_from_slice(piece);
        while let Some(text) = self.missing.front() {
            let found = self
                .unread
                .windows(text.len())
                .position(|window| window == text.as_slice());
            let Some(at) = found else {
                // The next piece may complete a text that begins at the end of this one.
                let kept = self.unread.len().saturating_sub(text.len());
                let _read = self.unread.drain(..kept);
                return false;
            };
            let _read = self.unread.drain(..at + text.len());
            let _found = self.missing.pop_front();
        }
        true
    }
}

/// Wait until the outage begins, or until the forwarder is gone.
async fn until_cut(link: &mut watch::Receiver<Link>) {
    let _state = link.wait_for(|state| *state == Link::Cut).await;
}

/// The TCP host and port of `database_url`.
fn address_of(database_url: &str) -> (String, u16) {
    let config: Config = database_url.parse().expect("a PostgreSQL URL");
    let host = match config.get_hosts() {
        [Host::Tcp(name)] => name.clone(),
        other => panic!("the forwarder needs one TCP host, and the URL names {other:?}"),
    };
    let port = config.get_ports().first().copied().unwrap_or(POSTGRES_PORT);
    (host, port)
}

/// `database_url` with `address` in the place of its host and port.
fn with_address(database_url: &str, address: &str) -> String {
    let (scheme, rest) = database_url.split_once("://").expect("a URL with a scheme");
    let (authority, path) = rest.split_once('/').expect("a URL with a database name");
    let user = match authority.rsplit_once('@') {
        Some((user, _)) => format!("{user}@"),
        None => String::new(),
    };
    format!("{scheme}://{user}{address}/{path}")
}
