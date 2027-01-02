//! A proxy between a client and PostgreSQL that cuts or holds a connection at a named place of the wire protocol: a reset, a cut before
//! `COMMIT` reaches the server, a cut after the server has committed and before its answer arrives, or a peer that stays silent.
//! Fault tests of several layers use it.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::broker::pools::session_core_pool_for_test_url;
use crate::test_support::server_address;
use perennial_core_db::db::CorePool;

/// Exact PostgreSQL wire-protocol v3 `CommandComplete("COMMIT")` frame:
/// tag `'C'`, big-endian length `11` (`4 + len("COMMIT\0")`), payload `"COMMIT\0"`.
/// PostgreSQL writes this frame strictly after committing the transaction to WAL.
const PG_COMMIT_COMPLETE_FRAME: &[u8] = b"C\x00\x00\x00\x0bCOMMIT\0";

/// Client-sent `COMMIT` with the zero byte that ends the text of a Simple Query
/// (`Q`) or Parse (`P`) frame: `BEGIN ISOLATION LEVEL READ COMMITTED` is no commit.
const PG_CLIENT_COMMIT_BYTES: &[u8] = b"COMMIT\0";

/// One-shot wire-level fault rule armed on [`TaskFaultProxy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireFaultRule {
    PassThrough,
    /// Intercept the next `CommandComplete("COMMIT")` reply from PostgreSQL and
    /// drop the TCP socket before forwarding it to the client.
    ResetOnNextCommitReply,
    /// Drop the TCP socket when the client sends `COMMIT`, before forwarding
    /// `COMMIT` to PostgreSQL (so PostgreSQL rolls back the open transaction).
    ResetBeforeNextCommitSend,
    /// When the client sends `COMMIT`, forward nothing more in either
    /// direction and send no FIN or RST: the client waits for a reply that
    /// never comes until its own deadline closes its socket; then the proxy
    /// closes the server side and PostgreSQL rolls the transaction back.
    SilentFromNextCommitSend,
    /// For a statement in autocommit, which commits when it completes: drop
    /// the TCP socket before forwarding the first server reply that holds
    /// these bytes. PostgreSQL sends the reply of an autocommit statement
    /// after its commit, so the statement is committed and the reply is lost.
    ResetOnNextReplyContaining(&'static [u8]),
    /// For a statement in autocommit: drop the TCP socket when the client
    /// sends its next message, before forwarding it, so nothing of the
    /// statement reaches PostgreSQL.
    ResetBeforeNextMessage,
    /// Drop the TCP socket before forwarding the first client message that
    /// holds these bytes, so nothing of that statement reaches PostgreSQL.
    /// The needle must be non-empty and must not start with `0x00` (Simple
    /// Query / Startup end) or `0x04` (`Sync` end), so non-matching
    /// connections never hold back the final byte of a completed message.
    ResetBeforeNextMessageContaining(&'static [u8]),
    /// For a statement in autocommit: forward nothing more in either direction
    /// from the client's next message on, and send no FIN or RST.
    SilentFromNextMessage,
}

/// What [`TaskFaultProxy`] does with a cancel request: a connection of its own
/// whose first message is the request. The proxy knows it on a plaintext
/// connection only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelRequestRule {
    /// Forward it, as each other connection.
    Forward,
    /// Keep it until [`TaskFaultProxy::release_cancel_requests`].
    Hold,
    /// Close its connection and forward nothing, as a pooler that takes no
    /// cancel request.
    Drop,
}

/// The length of a cancel request, and its first eight bytes: the length and
/// the request code 80877102.
const PG_CANCEL_REQUEST_BYTES: usize = 16;
const PG_CANCEL_REQUEST_HEAD: [u8; 8] = [0, 0, 0, 16, 0x04, 0xd2, 0x16, 0x2e];

struct ProxySharedState {
    rule: Mutex<WireFaultRule>,
    rule_changed: watch::Sender<u64>,
    cancel_rule: Mutex<CancelRequestRule>,
    /// The cancel requests that the proxy held or dropped.
    cancel_requests_taken: AtomicUsize,
    /// The held cancel requests that PostgreSQL handled after the release.
    cancel_requests_delivered: AtomicUsize,
    cancel_requests_released: CancellationToken,
    intercepted_commit_replies: AtomicUsize,
    intercepted_before_commits: AtomicUsize,
    silenced_commits: AtomicUsize,
    /// While set, the proxy closes each new connection at once and each
    /// open connection at its next read: the database cannot be reached.
    cut: AtomicBool,
    refused_connections: AtomicUsize,
}

/// In-process TCP fault proxy sitting between a [`CorePool`] and PostgreSQL.
pub struct TaskFaultProxy {
    addr: SocketAddr,
    shared: Arc<ProxySharedState>,
    cancel: CancellationToken,
}

impl TaskFaultProxy {
    pub async fn start_for_url(db_url: &str) -> Self {
        let upstream_addr = server_address(db_url).await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind in-process task fault proxy");
        let addr = listener.local_addr().expect("proxy local addr");
        let (rule_changed, _rule_rx) = watch::channel(0_u64);
        let shared = Arc::new(ProxySharedState {
            rule: Mutex::new(WireFaultRule::PassThrough),
            rule_changed,
            cancel_rule: Mutex::new(CancelRequestRule::Forward),
            cancel_requests_taken: AtomicUsize::new(0),
            cancel_requests_delivered: AtomicUsize::new(0),
            cancel_requests_released: CancellationToken::new(),
            intercepted_commit_replies: AtomicUsize::new(0),
            intercepted_before_commits: AtomicUsize::new(0),
            silenced_commits: AtomicUsize::new(0),
            cut: AtomicBool::new(false),
            refused_connections: AtomicUsize::new(0),
        });
        let cancel = CancellationToken::new();

        let accept_cancel = cancel.clone();
        let accept_shared = Arc::clone(&shared);
        drop(tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    biased;
                    () = accept_cancel.cancelled() => return,
                    res = listener.accept() => res,
                };
                let Ok((client, _peer)) = accepted else {
                    return;
                };
                if accept_shared.cut.load(Ordering::SeqCst) {
                    accept_shared
                        .refused_connections
                        .fetch_add(1, Ordering::SeqCst);
                    drop(client);
                    continue;
                }
                let conn_shared = Arc::clone(&accept_shared);
                let conn_cancel = accept_cancel.clone();
                drop(tokio::spawn(async move {
                    handle_connection(client, upstream_addr, conn_shared, conn_cancel).await;
                }));
            }
        }));

        Self {
            addr,
            shared,
            cancel,
        }
    }

    pub fn proxy_url_for(&self, db_url: &str) -> String {
        crate::test_support::proxied_url(db_url, self.addr)
    }

    /// [`TaskFaultProxy::proxy_url_for`] with plaintext connections
    /// (`sslmode=disable`): the proxy reads the messages of a connection, which
    /// TLS would hide.
    pub fn plaintext_url_for(&self, db_url: &str) -> String {
        let rewritten = self.proxy_url_for(db_url);
        let Some((base, query)) = rewritten.split_once('?') else {
            return format!("{rewritten}?sslmode=disable");
        };
        let kept: Vec<&str> = query
            .split('&')
            .filter(|parameter| !parameter.starts_with("sslmode="))
            .collect();
        match kept.is_empty() {
            true => format!("{base}?sslmode=disable"),
            false => format!("{base}?{}&sslmode=disable", kept.join("&")),
        }
    }

    pub async fn open_warm_pool(&self, db_url: &str) -> CorePool {
        let pool = session_core_pool_for_test_url(&self.proxy_url_for(db_url), 1);
        warm_pool_connection(&pool).await;
        pool
    }

    /// Arms the loss of the reply that holds `needle`, for a statement in
    /// autocommit ([`WireFaultRule::ResetOnNextReplyContaining`]).
    pub fn arm_reset_next_reply_containing(&self, needle: &'static [u8]) {
        self.arm(WireFaultRule::ResetOnNextReplyContaining(needle));
    }

    pub fn arm_reset_next_commit_reply(&self) {
        self.arm(WireFaultRule::ResetOnNextCommitReply);
    }

    pub fn arm_reset_before_next_commit(&self) {
        self.arm(WireFaultRule::ResetBeforeNextCommitSend);
    }

    pub fn intercepted_commit_replies(&self) -> usize {
        self.shared
            .intercepted_commit_replies
            .load(Ordering::SeqCst)
    }

    pub fn intercepted_before_commits(&self) -> usize {
        self.shared
            .intercepted_before_commits
            .load(Ordering::SeqCst)
    }

    /// Arms `rule` for the next matching traffic of any connection through the proxy.
    pub fn arm(&self, rule: WireFaultRule) {
        if let WireFaultRule::ResetBeforeNextMessageContaining(needle) = rule {
            validate_client_needle(needle);
        }
        let mut guard = self.shared.rule.lock().expect("proxy rule lock");
        *guard = rule;
        drop(guard);
        self.shared
            .rule_changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// Treats each later cancel request by `rule`.
    pub fn on_cancel_requests(&self, rule: CancelRequestRule) {
        *self.shared.cancel_rule.lock().expect("cancel rule lock") = rule;
    }

    /// The cancel requests that the proxy held or dropped so far.
    pub fn cancel_requests_taken(&self) -> usize {
        self.shared.cancel_requests_taken.load(Ordering::SeqCst)
    }

    /// Forwards the held cancel requests, and each later one at once.
    pub fn release_cancel_requests(&self) {
        self.shared.cancel_requests_released.cancel();
    }

    /// The held cancel requests that PostgreSQL handled: it closes the
    /// connection of a request after it signalled the backend.
    pub fn cancel_requests_delivered(&self) -> usize {
        self.shared.cancel_requests_delivered.load(Ordering::SeqCst)
    }

    /// Cut the database off: from now on every new connection is closed at
    /// once, and every open one at its next read.
    pub fn cut_connections(&self) {
        self.shared.cut.store(true, Ordering::SeqCst);
    }

    /// Let connections through again.
    pub fn restore_connections(&self) {
        self.shared.cut.store(false, Ordering::SeqCst);
    }

    /// The connections that the proxy closed at once while it was cut.
    pub fn refused_connections(&self) -> usize {
        self.shared.refused_connections.load(Ordering::SeqCst)
    }

    /// How many times each rule fired: lost commit replies, cuts before a
    /// `COMMIT`, silenced `COMMIT`s.
    pub fn fired(&self) -> (usize, usize, usize) {
        (
            self.shared
                .intercepted_commit_replies
                .load(Ordering::SeqCst),
            self.shared
                .intercepted_before_commits
                .load(Ordering::SeqCst),
            self.shared.silenced_commits.load(Ordering::SeqCst),
        )
    }
}

impl Drop for TaskFaultProxy {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Length of the longest suffix of `buf` that is a strict prefix of `needle`.
fn trailing_prefix_len(buf: &[u8], needle: &[u8]) -> usize {
    let max_check = buf.len().min(needle.len().saturating_sub(1));
    for len in (1..=max_check).rev() {
        if buf[buf.len() - len..] == needle[..len] {
            return len;
        }
    }
    0
}

fn try_trigger_rule(shared: &ProxySharedState, expected: WireFaultRule) -> bool {
    let mut guard = shared.rule.lock().expect("proxy rule lock");
    if *guard == expected {
        *guard = WireFaultRule::PassThrough;
        match expected {
            WireFaultRule::ResetOnNextCommitReply
            | WireFaultRule::ResetOnNextReplyContaining(_) => {
                shared
                    .intercepted_commit_replies
                    .fetch_add(1, Ordering::SeqCst);
            }
            WireFaultRule::ResetBeforeNextCommitSend
            | WireFaultRule::ResetBeforeNextMessage
            | WireFaultRule::ResetBeforeNextMessageContaining(_) => {
                shared
                    .intercepted_before_commits
                    .fetch_add(1, Ordering::SeqCst);
            }
            WireFaultRule::SilentFromNextCommitSend | WireFaultRule::SilentFromNextMessage => {
                shared.silenced_commits.fetch_add(1, Ordering::SeqCst);
            }
            WireFaultRule::PassThrough => {}
        }
        drop(guard);
        shared
            .rule_changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        true
    } else {
        false
    }
}

const fn client_needle_of(rule: WireFaultRule) -> Option<&'static [u8]> {
    match rule {
        WireFaultRule::ResetBeforeNextCommitSend | WireFaultRule::SilentFromNextCommitSend => {
            Some(PG_CLIENT_COMMIT_BYTES)
        }
        WireFaultRule::ResetBeforeNextMessageContaining(needle) => Some(needle),
        WireFaultRule::PassThrough
        | WireFaultRule::ResetOnNextCommitReply
        | WireFaultRule::ResetOnNextReplyContaining(_)
        | WireFaultRule::ResetBeforeNextMessage
        | WireFaultRule::SilentFromNextMessage => None,
    }
}

const fn reply_needle_of(rule: WireFaultRule) -> Option<&'static [u8]> {
    match rule {
        WireFaultRule::ResetOnNextCommitReply => Some(PG_COMMIT_COMPLETE_FRAME),
        WireFaultRule::ResetOnNextReplyContaining(needle) => Some(needle),
        WireFaultRule::PassThrough
        | WireFaultRule::ResetBeforeNextCommitSend
        | WireFaultRule::SilentFromNextCommitSend
        | WireFaultRule::ResetBeforeNextMessage
        | WireFaultRule::ResetBeforeNextMessageContaining(_)
        | WireFaultRule::SilentFromNextMessage => None,
    }
}

/// Takes the cancel request that opens `client` off its socket. `None`, with
/// nothing taken, when the first message is another one.
async fn take_cancel_request(client: &mut TcpStream) -> Option<[u8; PG_CANCEL_REQUEST_BYTES]> {
    let mut head = [0u8; PG_CANCEL_REQUEST_HEAD.len()];
    loop {
        match client.peek(&mut head).await {
            Ok(0) | Err(_) => return None,
            Ok(peeked) if peeked == head.len() => break,
            Ok(_part) => tokio::time::sleep(Duration::from_millis(1)).await,
        }
    }
    if head != PG_CANCEL_REQUEST_HEAD {
        return None;
    }
    let mut request = [0u8; PG_CANCEL_REQUEST_BYTES];
    client.read_exact(&mut request).await.ok()?;
    Some(request)
}

/// Holds `request` until the release, then gives it to PostgreSQL and waits
/// until PostgreSQL handled it.
async fn deliver_after_the_release(
    request: [u8; PG_CANCEL_REQUEST_BYTES],
    upstream_addr: SocketAddr,
    shared: &ProxySharedState,
) {
    shared.cancel_requests_released.cancelled().await;
    let mut upstream = TcpStream::connect(upstream_addr)
        .await
        .expect("connect for a held cancel request");
    upstream
        .write_all(&request)
        .await
        .expect("write a held cancel request");
    let mut answer = Vec::new();
    let _closed = upstream.read_to_end(&mut answer).await;
    shared
        .cancel_requests_delivered
        .fetch_add(1, Ordering::SeqCst);
}

/// What the proxy does with a new connection before it opens the server side.
enum FirstMessage {
    /// Connect it to PostgreSQL.
    Connect,
    /// It was a cancel request that the rule of the proxy took.
    CancelRequestTaken,
}

/// Applies the cancel request rule of the proxy to the new connection
/// `client`.
async fn serve_first_message(
    client: &mut TcpStream,
    upstream_addr: SocketAddr,
    shared: &ProxySharedState,
) -> FirstMessage {
    let rule = *shared.cancel_rule.lock().expect("cancel rule lock");
    if rule == CancelRequestRule::Forward {
        return FirstMessage::Connect;
    }
    let Some(request) = take_cancel_request(client).await else {
        return FirstMessage::Connect;
    };
    shared.cancel_requests_taken.fetch_add(1, Ordering::SeqCst);
    if rule == CancelRequestRule::Hold {
        deliver_after_the_release(request, upstream_addr, shared).await;
    }
    FirstMessage::CancelRequestTaken
}

async fn handle_connection(
    mut client: TcpStream,
    upstream_addr: SocketAddr,
    shared: Arc<ProxySharedState>,
    cancel: CancellationToken,
) {
    let first = tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        first = serve_first_message(&mut client, upstream_addr, &shared) => first,
    };
    match first {
        FirstMessage::Connect => {}
        FirstMessage::CancelRequestTaken => return,
    }
    let mut upstream = tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        res = TcpStream::connect(upstream_addr) => match res {
            Ok(stream) => stream,
            Err(_) => return,
        },
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);

    let mut c2u_buf = [0u8; 8192];
    let mut u2c_buf = [0u8; 8192];
    let mut c2u_pending: Vec<u8> = Vec::new();
    let mut u2c_pending: Vec<u8> = Vec::new();
    let mut rule_watch = shared.rule_changed.subscribe();
    let mut silent = false;

    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            changed = rule_watch.changed(), if !silent && (!c2u_pending.is_empty() || !u2c_pending.is_empty()) => {
                if changed.is_err() || shared.cut.load(Ordering::SeqCst) {
                    return;
                }
                let rule = *shared.rule.lock().expect("proxy rule lock");
                if !c2u_pending.is_empty() && client_needle_of(rule).is_none() {
                    if upstream.write_all(&c2u_pending).await.is_err() {
                        return;
                    }
                    c2u_pending.clear();
                }
                if !u2c_pending.is_empty() && reply_needle_of(rule).is_none() {
                    if client.write_all(&u2c_pending).await.is_err() {
                        return;
                    }
                    u2c_pending.clear();
                }
            }
            read_c = client.read(&mut c2u_buf) => {
                let Ok(n) = read_c else { return };
                if n == 0 || shared.cut.load(Ordering::SeqCst) {
                    return;
                }
                if silent {
                    // A silent peer: read and drop, so the client's close is seen.
                    continue;
                }
                let rule = *shared.rule.lock().expect("proxy rule lock");
                if matches!(
                    rule,
                    WireFaultRule::ResetBeforeNextMessage | WireFaultRule::SilentFromNextMessage
                ) && try_trigger_rule(&shared, rule)
                {
                    if rule == WireFaultRule::SilentFromNextMessage {
                        silent = true;
                        continue;
                    }
                    return;
                }
                if let Some(needle) = client_needle_of(rule) {
                    c2u_pending.extend_from_slice(&c2u_buf[..n]);
                    if find_subslice(&c2u_pending, needle).is_some()
                        && try_trigger_rule(&shared, rule)
                    {
                        if rule == WireFaultRule::SilentFromNextCommitSend {
                            silent = true;
                            c2u_pending.clear();
                            continue;
                        }
                        // Drop both sockets immediately without forwarding the matched bytes.
                        return;
                    }
                    let hold = trailing_prefix_len(&c2u_pending, needle);
                    let flush_len = c2u_pending.len() - hold;
                    if flush_len > 0 && upstream.write_all(&c2u_pending[..flush_len]).await.is_err() {
                        return;
                    }
                    c2u_pending.drain(..flush_len);
                } else {
                    if !c2u_pending.is_empty() {
                        if upstream.write_all(&c2u_pending).await.is_err() {
                            return;
                        }
                        c2u_pending.clear();
                    }
                    if upstream.write_all(&c2u_buf[..n]).await.is_err() {
                        return;
                    }
                }
            }
            read_u = upstream.read(&mut u2c_buf) => {
                let Ok(n) = read_u else { return };
                if n == 0 || shared.cut.load(Ordering::SeqCst) {
                    return;
                }
                if silent {
                    continue;
                }
                let rule = *shared.rule.lock().expect("proxy rule lock");
                if let Some(needle) = reply_needle_of(rule) {
                    u2c_pending.extend_from_slice(&u2c_buf[..n]);
                    if find_subslice(&u2c_pending, needle).is_some()
                        && try_trigger_rule(&shared, rule)
                    {
                        // PostgreSQL has already committed; sever socket before delivering reply.
                        return;
                    }
                    let hold = trailing_prefix_len(&u2c_pending, needle);
                    let flush_len = u2c_pending.len() - hold;
                    if flush_len > 0 && client.write_all(&u2c_pending[..flush_len]).await.is_err() {
                        return;
                    }
                    u2c_pending.drain(..flush_len);
                } else {
                    if !u2c_pending.is_empty() {
                        if client.write_all(&u2c_pending).await.is_err() {
                            return;
                        }
                        u2c_pending.clear();
                    }
                    if client.write_all(&u2c_buf[..n]).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

pub async fn warm_pool_connection(pool: &CorePool) {
    let deadline = pool.caller_work_deadline();
    let conn = pool
        .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
        .await
        .expect("warm up proxy pool connection");
    drop(conn);
}

fn validate_client_needle(needle: &[u8]) {
    assert!(
        !needle.is_empty() && !matches!(needle[0], 0x00 | 0x04),
        "ResetBeforeNextMessageContaining needle must be non-empty and must not start \
         with 0x00 or 0x04"
    );
}

#[cfg(test)]
mod tests {
    use super::validate_client_needle;

    #[test]
    fn client_needle_accepts_non_boundary_first_byte() {
        validate_client_needle(b"\x01\x90test");
    }

    #[test]
    #[should_panic(expected = "must not start")]
    fn client_needle_rejects_empty() {
        validate_client_needle(b"");
    }

    #[test]
    #[should_panic(expected = "must not start")]
    fn client_needle_rejects_zero_first_byte() {
        validate_client_needle(b"\x00\x05BEGUN");
    }

    #[test]
    #[should_panic(expected = "must not start")]
    fn client_needle_rejects_sync_tail_first_byte() {
        validate_client_needle(b"\x04\x01rest");
    }
}
