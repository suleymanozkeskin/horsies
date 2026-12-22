//! Task-path fault tests against live PostgreSQL with wire-level TCP fault injection.
//!
//! Uses an in-process PostgreSQL wire-protocol v3 fault proxy (`TaskFaultProxy`)
//! capable of pass-through, peer reset, pre-commit disconnect (before `COMMIT`
//! reaches PostgreSQL), post-commit reply interception (immediately after
//! PostgreSQL emits `CommandComplete("COMMIT")` so the transaction is durably
//! committed in WAL while the client observes an interrupted connection), and
//! a silent peer at `COMMIT` (the proxy holds the `COMMIT` and every later
//! byte, sends no FIN or RST, and closes the server side only when the client
//! closes its socket, so PostgreSQL rolls the transaction back). The wake-up
//! fault tests of the workflow engine share the proxy.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Timelike};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{lookup_host, TcpListener, TcpStream};
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, read_task_run_inputs, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimRouteInput, ClaimedAttempt, ReplacedAttempt,
    SkippedTaskNameIds, TaskRunInputKey, UnbegunClassification,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task, send_task_batch, NoticeDrain, SendItemOutcome, SendLimitDisposition, SendMode,
    SendTaskError,
};
use crate::broker::error::BrokerError;
use crate::broker::expiry_and_orphans::run_lease_expiry_pass;
use crate::broker::outbox::{
    call_answer_outbox, ensure_app_outbox_schema, outbox_send_in_tx, verify_separate_app_database,
    AppOutbox, AppliedCommandOutcome, CallAnswerOutcome, FIXTURE_RETENTION,
};
use crate::broker::output_chunks::{
    append_output_chunk, append_output_end_marker, read_output_chunks, AppendOutputChunkRequest,
    AppendOutputEndRequest, AppendOutputOutcome, OutputChunkData, OutputChunkKind,
    ReadOutputChunksRequest, ReadOutputOutcome,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::ExecutionMode;
use crate::broker::repeat::{
    repeat_task_send, repeat_task_send_batch, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    RepeatOutcome,
};
use crate::broker::run_limits::{
    run_arrival_pass, run_grow_pass, set_max_open, SetMaxOpenOutcome, SetMaxOpenRequest,
};
use crate::broker::schedules::{
    fire_schedule_now, fire_schedule_slot, sync_code_schedules, CodeScheduleInput,
    FireScheduleNowOutcome, FireScheduleNowRequest, FireScheduleSlotOutcome, FireSlotOutcome,
    ScheduleTarget,
};
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
    TerminalizationError,
};
use crate::catalog::{BuiltInCode, ChildProcessExitKind, RunEndKind, SeatEndCode};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::config::{IntervalSchedule, SchedulePattern};
use crate::core::defaults::END_BATCH_MAXIMUM;
use crate::core::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, OptionSource,
    PrepareSendConfig, PreparedTaskSend, TaskSendBatch, TaskSendDue, TaskSendItem,
};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::lifecycle::{AttemptFence, ExitFacts, SoloProbationDecision};
use crate::core::task::SendOnce;
use crate::db::{CorePool, IsolationLevel, StatementFailure};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::TestDatabase;
use crate::worker::claim_pass::{begin_claimed_ahead, ClaimedAheadAttempt, ReadAttempt};
use crate::worker::probation::{
    classify_child_exit, record_child_process_incident, ChildExitTrigger, ChildOccupantFacts,
};
use crate::worker::relay::{
    apply_outbox_row_to_horsies, fetch_app_outbox_page, relay_app_outbox, PassPosition,
};

/// Exact PostgreSQL wire-protocol v3 `CommandComplete("COMMIT")` frame:
/// tag `'C'`, big-endian length `11` (`4 + len("COMMIT\0")`), payload `"COMMIT\0"`.
/// PostgreSQL writes this frame strictly after committing the transaction to WAL.
const PG_COMMIT_COMPLETE_FRAME: &[u8] = b"C\x00\x00\x00\x0bCOMMIT\0";

/// Client-sent `COMMIT` with the zero byte that ends the text of a Simple Query
/// (`Q`) or Parse (`P`) frame: `BEGIN ISOLATION LEVEL READ COMMITTED` is no commit.
const PG_CLIENT_COMMIT_BYTES: &[u8] = b"COMMIT\0";

/// One-shot wire-level fault rule armed on [`TaskFaultProxy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WireFaultRule {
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
    /// For a statement in autocommit: forward nothing more in either direction
    /// from the client's next message on, and send no FIN or RST.
    SilentFromNextMessage,
}

/// What [`TaskFaultProxy`] does with a cancel request: a connection of its own
/// whose first message is the request. The proxy knows it on a plaintext
/// connection only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelRequestRule {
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
pub(crate) struct TaskFaultProxy {
    addr: SocketAddr,
    shared: Arc<ProxySharedState>,
    cancel: CancellationToken,
}

impl TaskFaultProxy {
    pub(crate) async fn start_for_url(db_url: &str) -> Self {
        let upstream_addr = resolve_upstream_addr(db_url).await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind in-process task fault proxy");
        let addr = listener.local_addr().expect("proxy local addr");
        let shared = Arc::new(ProxySharedState {
            rule: Mutex::new(WireFaultRule::PassThrough),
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

    pub(crate) fn proxy_url_for(&self, db_url: &str) -> String {
        crate::test_support::proxied_url(db_url, self.addr)
    }

    /// [`TaskFaultProxy::proxy_url_for`] with plaintext connections
    /// (`sslmode=disable`): the proxy reads the messages of a connection, which
    /// TLS would hide.
    pub(crate) fn plaintext_url_for(&self, db_url: &str) -> String {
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

    async fn open_warm_pool(&self, db_url: &str) -> CorePool {
        let pool = session_core_pool_for_test_url(&self.proxy_url_for(db_url), 1);
        warm_pool_connection(&pool).await;
        pool
    }

    /// Arms the loss of the reply that holds `needle`, for a statement in
    /// autocommit ([`WireFaultRule::ResetOnNextReplyContaining`]).
    fn arm_reset_next_reply_containing(&self, needle: &'static [u8]) {
        let mut guard = self.shared.rule.lock().expect("proxy rule lock");
        *guard = WireFaultRule::ResetOnNextReplyContaining(needle);
    }

    fn arm_reset_next_commit_reply(&self) {
        let mut guard = self.shared.rule.lock().expect("proxy rule lock");
        *guard = WireFaultRule::ResetOnNextCommitReply;
    }

    fn arm_reset_before_next_commit(&self) {
        let mut guard = self.shared.rule.lock().expect("proxy rule lock");
        *guard = WireFaultRule::ResetBeforeNextCommitSend;
    }

    fn intercepted_commit_replies(&self) -> usize {
        self.shared
            .intercepted_commit_replies
            .load(Ordering::SeqCst)
    }

    fn intercepted_before_commits(&self) -> usize {
        self.shared
            .intercepted_before_commits
            .load(Ordering::SeqCst)
    }

    /// Arms `rule` for the next `COMMIT` of any connection through the proxy.
    pub(crate) fn arm(&self, rule: WireFaultRule) {
        let mut guard = self.shared.rule.lock().expect("proxy rule lock");
        *guard = rule;
    }

    /// Treats each later cancel request by `rule`.
    pub(crate) fn on_cancel_requests(&self, rule: CancelRequestRule) {
        *self.shared.cancel_rule.lock().expect("cancel rule lock") = rule;
    }

    /// The cancel requests that the proxy held or dropped so far.
    pub(crate) fn cancel_requests_taken(&self) -> usize {
        self.shared.cancel_requests_taken.load(Ordering::SeqCst)
    }

    /// Forwards the held cancel requests, and each later one at once.
    pub(crate) fn release_cancel_requests(&self) {
        self.shared.cancel_requests_released.cancel();
    }

    /// The held cancel requests that PostgreSQL handled: it closes the
    /// connection of a request after it signalled the backend.
    pub(crate) fn cancel_requests_delivered(&self) -> usize {
        self.shared.cancel_requests_delivered.load(Ordering::SeqCst)
    }

    /// Cut the database off: from now on every new connection is closed at
    /// once, and every open one at its next read.
    pub(crate) fn cut_connections(&self) {
        self.shared.cut.store(true, Ordering::SeqCst);
    }

    /// Let connections through again.
    pub(crate) fn restore_connections(&self) {
        self.shared.cut.store(false, Ordering::SeqCst);
    }

    /// The connections that the proxy closed at once while it was cut.
    pub(crate) fn refused_connections(&self) -> usize {
        self.shared.refused_connections.load(Ordering::SeqCst)
    }

    /// How many times each rule fired: lost commit replies, cuts before a
    /// `COMMIT`, silenced `COMMIT`s.
    pub(crate) fn fired(&self) -> (usize, usize, usize) {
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
            WireFaultRule::ResetBeforeNextCommitSend | WireFaultRule::ResetBeforeNextMessage => {
                shared
                    .intercepted_before_commits
                    .fetch_add(1, Ordering::SeqCst);
            }
            WireFaultRule::SilentFromNextCommitSend | WireFaultRule::SilentFromNextMessage => {
                shared.silenced_commits.fetch_add(1, Ordering::SeqCst);
            }
            WireFaultRule::PassThrough => {}
        }
        true
    } else {
        false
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
    let mut silent = false;

    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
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
                if matches!(
                    rule,
                    WireFaultRule::ResetBeforeNextCommitSend
                        | WireFaultRule::SilentFromNextCommitSend
                ) {
                    c2u_pending.extend_from_slice(&c2u_buf[..n]);
                    if find_subslice(&c2u_pending, PG_CLIENT_COMMIT_BYTES).is_some()
                        && try_trigger_rule(&shared, rule)
                    {
                        if rule == WireFaultRule::SilentFromNextCommitSend {
                            silent = true;
                            c2u_pending.clear();
                            continue;
                        }
                        // Drop both sockets immediately without forwarding COMMIT.
                        return;
                    }
                    let hold = trailing_prefix_len(&c2u_pending, PG_CLIENT_COMMIT_BYTES);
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
                let reply_needle = match rule {
                    WireFaultRule::ResetOnNextCommitReply => Some(PG_COMMIT_COMPLETE_FRAME),
                    WireFaultRule::ResetOnNextReplyContaining(needle) => Some(needle),
                    WireFaultRule::PassThrough
                    | WireFaultRule::ResetBeforeNextCommitSend
                    | WireFaultRule::SilentFromNextCommitSend
                    | WireFaultRule::ResetBeforeNextMessage
                    | WireFaultRule::SilentFromNextMessage => None,
                };
                if let Some(needle) = reply_needle {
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

async fn resolve_upstream_addr(db_url: &str) -> SocketAddr {
    let (_, rest) = db_url.split_once("://").expect("URL has scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };
    let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
        let (ipv6, remainder) = after_open.split_once(']').expect("closing IPv6 bracket");
        let port = remainder
            .strip_prefix(':')
            .map(|p| p.parse::<u16>().expect("valid port"))
            .unwrap_or(5432);
        (ipv6, port)
    } else if let Some((h, p)) = host_port.rsplit_once(':') {
        (h, p.parse::<u16>().expect("valid port"))
    } else {
        (host_port, 5432)
    };

    lookup_host((host, port))
        .await
        .expect("resolve PostgreSQL host:port")
        .next()
        .expect("at least one PostgreSQL socket address")
}

async fn warm_pool_connection(pool: &CorePool) {
    let deadline = pool.caller_work_deadline();
    let conn = pool
        .checkout_before(crate::db::CheckoutClass::Batch, deadline)
        .await
        .expect("warm up proxy pool connection");
    drop(conn);
}

async fn seed_all_builtin_error_codes(fx: &TaskSendFixture) {
    let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
    codes.push("TASK_CANCELLED");
    codes.push("CANCELLED_BY_RUN");
    codes.push("CUSTOM_TRANSIENT");
    for (idx, code) in codes.iter().enumerate() {
        let id = 4000 + idx as i32;
        sql::query(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(id)
        .bind(*code)
        .execute(&fx.pool)
        .await
        .expect("seed error code");
    }
}

async fn route_for_queue_mode(
    fx: &TaskSendFixture,
    queue_name: &str,
    mode: ExecutionMode,
) -> (i32, i16) {
    let queue_id = fx.ids.queues[queue_name];
    let route_id: i32 = sql::query_scalar(
        "SELECT route_id FROM horsies.horsies_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
    )
    .bind(queue_id)
    .bind(mode.to_db_code())
    .fetch_one(&fx.pool)
    .await
    .expect("resolve claim route");
    (route_id, queue_id)
}

async fn prepare_plain_send(
    fx: &TaskSendFixture,
    task_name: &str,
    payload: &[u8],
    max_attempts: i16,
    once: Option<SendOnce>,
    due: TaskSendDue,
    run_limit: Option<DeclaredRunLimitBinding>,
) -> PreparedTaskSend {
    let now = fx.db_now().await;
    let id = fx.mint_id_at_db_now().await;
    let item = TaskSendItem {
        task_run_id: Some(id),
        task_name: task_name.to_owned(),
        queue_override: None,
        plain_input: payload.to_vec(),
        priority: 50,
        priority_source: OptionSource::Definition,
        max_attempts,
        retention_class_id: fx.period_14d_class,
        retention_source: OptionSource::Definition,
        due,
        deadline: None,
        once,
        declared_run_limit: run_limit,
        trace: None,
        sent_at: Some(now),
    };
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare task send")
}

async fn send_and_claim_begin(
    fx: &TaskSendFixture,
    task_name: &str,
    queue_name: &str,
    mode: ExecutionMode,
    payload: &[u8],
    max_attempts: i16,
) -> (AttemptFence, i32) {
    let prepared = prepare_plain_send(
        fx,
        task_name,
        payload,
        max_attempts,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send task");
    let task_run_id = match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let (route_id, queue_id) = route_for_queue_mode(fx, queue_name, mode).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: mode,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(16),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim attempts");
    let row = claimed
        .claimed
        .iter()
        .find(|c| c.task_run_id == task_run_id)
        .expect("claimed our task");
    let begin_item = BeginAttemptItem::from_claimed(row, None);
    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[begin_item],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin attempt");
    assert!(matches!(
        begun.outcomes.get(&task_run_id),
        Some(BeginAttemptOutcome::Begun { .. })
    ));

    (
        AttemptFence {
            task_run_id,
            worker_id: fx.ids.worker_id,
            claim_generation: row.claim_generation,
            attempt: row.attempt,
        },
        route_id,
    )
}

fn is_outcome_unknown_statement(failure: &StatementFailure) -> bool {
    matches!(failure, StatementFailure::OutcomeUnknown { .. })
}

// ===========================================================================
// 1. Lost begin reply (`reset_peer` after PG commits parent batch begin)
// ===========================================================================

#[tokio::test]
async fn fault_lost_begin_reply_reset_peer_reconciles_without_duplicates() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let p1 = prepare_plain_send(
        &fx,
        "plain_task",
        b"begin-lost-1",
        3,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let p2 = prepare_plain_send(
        &fx,
        "plain_task",
        b"begin-lost-2",
        3,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let _ = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &p1,
        SendMode::Fresh,
    )
    .await
    .expect("send p1");
    let _ = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &p2,
        SendMode::Fresh,
    )
    .await
    .expect("send p2");

    let (route_id, queue_id) = route_for_queue_mode(&fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim both attempts");
    assert_eq!(claimed.claimed.len(), 2);

    let begin_items: Vec<BeginAttemptItem> = claimed
        .claimed
        .iter()
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();

    // Route parent batch begin through TCP fault proxy and sever right after PG commits.
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;
    // The begin of a plain batch is one statement in autocommit: it commits when it
    // completes, so the lost reply is the reply of the update.
    proxy.arm_reset_next_reply_containing(b"UPDATE 2\0");

    let first_err = begin_attempt_batch(
        &proxy_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect_err("lost commit reply must fail with OutcomeUnknown");
    assert!(
        matches!(&first_err, BrokerError::Statement(f) if is_outcome_unknown_statement(f)),
        "expected OutcomeUnknown after post-commit TCP reset, got {first_err:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    // Verify PostgreSQL durably committed state = 3 for both items with zero duplicates.
    let mut stored_begun_ats = Vec::new();
    for item in &begin_items {
        let (state, worker_id, gen, claims, begun_at): (
            i16,
            Option<i32>,
            Option<i64>,
            i16,
            Option<chrono::DateTime<chrono::Utc>>,
        ) = sql::query_as(
            "SELECT state, worker_id, claim_generation, claims, begun_at \
             FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(item.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("attempt row present");
        assert_eq!(state, 3);
        assert_eq!(worker_id, Some(fx.ids.worker_id));
        assert_eq!(gen, Some(item.claim_generation));
        assert_eq!(claims, 1);
        stored_begun_ats.push((item.task_run_id, begun_at.expect("begun_at set")));
    }

    // Worker reconciles the lost begin reply by re-sending the identical batch.
    let reconciled = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("reconcile lost begin reply");
    assert_eq!(reconciled.outcomes.len(), 2);
    for (task_run_id, expected_begun_at) in stored_begun_ats {
        match reconciled.outcomes.get(&task_run_id) {
            Some(BeginAttemptOutcome::AlreadyBegun {
                begun_at,
                stop_requested: None,
                ..
            }) => assert_eq!(*begun_at, expected_begun_at),
            other => panic!("expected AlreadyBegun for {task_run_id}, got {other:?}"),
        }
    }

    // Complete both reconciled attempts cleanly and confirm exactly one end row each.
    let end_items: Vec<EndTaskRunItem> = begin_items
        .iter()
        .map(|b| {
            EndTaskRunItem::worker_completed(
                AttemptFence {
                    task_run_id: b.task_run_id,
                    worker_id: fx.ids.worker_id,
                    claim_generation: b.claim_generation,
                    attempt: b.attempt,
                },
                fx.period_14d_class,
                Some(b"ok".to_vec()),
            )
        })
        .collect();
    let ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &end_items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("end reconciled attempts");
    assert!(ended
        .results
        .iter()
        .all(|(_, o)| matches!(o, EndTaskRunItemOutcome::Applied { .. })));

    let end_count: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_run_ends")
        .fetch_one(&fx.pool)
        .await
        .expect("count ends");
    assert_eq!(end_count, 2);
    proxy_pool.close();
}

/// Two plain attempts, both claimed. The first can be begun. The claim lease
/// of the second has run out, so the update of the begin does not begin it and
/// its classification writes (it gives the attempt back to waiting).
async fn claim_one_live_and_one_expired_attempt(
    fx: &TaskSendFixture,
) -> (ClaimedAttempt, ClaimedAttempt) {
    let mut sent_ids = Vec::new();
    for payload in [b"classify-fault-live".as_slice(), b"classify-fault-expired"] {
        let prepared = prepare_plain_send(
            fx,
            "plain_task",
            payload,
            3,
            None,
            TaskSendDue::Immediate,
            None,
        )
        .await;
        match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send task")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => sent_ids.push(task_run_id),
            other => panic!("expected Sent, got {other:?}"),
        }
    }
    let (route_id, queue_id) = route_for_queue_mode(fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim both attempts")
    .claimed;
    assert_eq!(claimed.len(), 2);
    let take = |id: Uuid| {
        claimed
            .iter()
            .find(|c| c.task_run_id == id)
            .expect("claimed attempt")
            .clone()
    };
    let (live, expired) = (take(sent_ids[0]), take(sent_ids[1]));
    sql::query(
        "UPDATE horsies.horsies_attempt_queue \
         SET claimed_at = horsies.horsies_now() - interval '10 seconds', \
             lease_until = horsies.horsies_now() - interval '1 second' \
         WHERE task_run_id = $1",
    )
    .bind(expired.task_run_id)
    .execute(&fx.pool)
    .await
    .expect("expire the claim lease of one attempt");
    (live, expired)
}

async fn attempt_queue_state(fx: &TaskSendFixture, task_run_id: Uuid) -> i16 {
    sql::query_scalar("SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("attempt row present")
}

/// The classification transaction of a begin batch fails after its update
/// has committed. The batch answers with the begun attempt and names the
/// attempt that it could not classify. That attempt stays claimed and not
/// begun, its claim expires, and it is claimed again with no attempt spent.
#[tokio::test]
async fn a_failed_classification_keeps_the_begun_attempts_and_leaves_the_others_claimed() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let (live, expired) = claim_one_live_and_one_expired_attempt(&fx).await;
    let items = [
        BeginAttemptItem::from_claimed(&live, None),
        BeginAttemptItem::from_claimed(&expired, None),
    ];

    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;
    // The update is in autocommit and sends no COMMIT. The first COMMIT is the one of
    // the classification transaction.
    proxy.arm_reset_before_next_commit();
    let result = begin_attempt_batch(
        &proxy_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        &items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("a failed classification does not fail the batch");
    assert_eq!(proxy.intercepted_before_commits(), 1);

    assert!(matches!(
        result.outcomes.get(&live.task_run_id),
        Some(BeginAttemptOutcome::Begun { .. })
    ));
    assert!(!result.outcomes.contains_key(&expired.task_run_id));
    match &result.unbegun {
        UnbegunClassification::Failed(failures) => {
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].not_classified, vec![expired.task_run_id]);
            assert!(
                matches!(failures[0].cause, BrokerError::Statement(_)),
                "the cause is the failed statement, got {:?}",
                failures[0].cause
            );
        }
        UnbegunClassification::Complete => panic!("the classification failure was dropped"),
    }
    proxy_pool.close();

    // The classification rolled back: the expired claim is still a claim.
    assert_eq!(attempt_queue_state(&fx, live.task_run_id).await, 3);
    assert_eq!(attempt_queue_state(&fx, expired.task_run_id).await, 2);

    // The begun attempt runs to its end, one attempt.
    let ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[EndTaskRunItem::worker_completed(
            AttemptFence {
                task_run_id: live.task_run_id,
                worker_id: fx.ids.worker_id,
                claim_generation: live.claim_generation,
                attempt: live.attempt,
            },
            fx.period_14d_class,
            Some(b"ok".to_vec()),
        )],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("end the begun attempt");
    assert!(ended
        .results
        .iter()
        .all(|(_, o)| matches!(o, EndTaskRunItemOutcome::Applied { .. })));

    // The claim of the other attempt expires as a claim that never began, and the attempt
    // is claimed again as the same attempt.
    assert_eq!(
        run_lease_expiry_pass(
            &fx.core,
            StatementLog::Off,
            crate::broker::expiry_and_orphans::PassBatchSize::from_constant(64)
        )
        .await
        .expect("lease expiry pass"),
        1
    );
    assert_eq!(attempt_queue_state(&fx, expired.task_run_id).await, 1);
    let (route_id, queue_id) = route_for_queue_mode(&fx, "default", ExecutionMode::Isolated).await;
    let again = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim again")
    .claimed;
    let reclaimed = again
        .iter()
        .find(|c| c.task_run_id == expired.task_run_id)
        .expect("the attempt is claimed again");
    assert_eq!(reclaimed.attempt, expired.attempt, "no attempt was spent");
    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(reclaimed, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin the claimed again attempt");
    assert!(matches!(
        begun.outcomes.get(&expired.task_run_id),
        Some(BeginAttemptOutcome::Begun { .. })
    ));
    assert!(matches!(begun.unbegun, UnbegunClassification::Complete));
}

/// The same failure inside the worker's begin pass: the begun attempt goes to
/// dispatch, and the attempt that was not classified waits for the same begin
/// again. It is not counted as reconciled. The begin sent again classifies it:
/// its claim lease had run out, so it waits in the queue again.
#[tokio::test]
async fn the_worker_dispatches_the_begun_attempts_when_the_classification_fails() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let (live, expired) = claim_one_live_and_one_expired_attempt(&fx).await;
    let held_claims = crate::worker::held_claims::HeldClaims::default();
    let ahead = |claimed: &ClaimedAttempt| ClaimedAheadAttempt {
        read: ReadAttempt {
            claimed: claimed.clone(),
            hold: held_claims.hold(claimed.task_run_id, claimed.claim_generation),
            options_encoded: Vec::new(),
            max_attempts: 3,
            deadline_scope: None,
            trace_id: None,
            trace_carrier: None,
            rerun_root_task_run_id: None,
            lineage: crate::core::task::AttemptLineage::of_plain_send(),
            tree_root: crate::core::value_codec::CodecRoot::task_run(claimed.task_run_id),
            step_seq: None,
            replaced_attempt: ReplacedAttempt::FirstAttempt,
        },
        input: b"input".to_vec(),
    };
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;
    proxy.arm_reset_before_next_commit();

    let pass = begin_claimed_ahead(
        &proxy_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        &[ahead(&live), ahead(&expired)],
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await;
    proxy_pool.close();

    assert_eq!(proxy.intercepted_before_commits(), 1);
    let dispatched: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|a| a.task_run_id)
        .collect();
    assert_eq!(dispatched, vec![live.task_run_id]);
    let unanswered: Vec<Uuid> = pass
        .begin_unanswered
        .iter()
        .map(|a| a.read.claimed.task_run_id)
        .collect();
    assert_eq!(unanswered, vec![expired.task_run_id]);
    assert_eq!(pass.reconciled_without_dispatch, 0);
    assert_eq!(attempt_queue_state(&fx, live.task_run_id).await, 3);
    assert_eq!(attempt_queue_state(&fx, expired.task_run_id).await, 2);

    let again = begin_claimed_ahead(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &pass.begin_unanswered,
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await;
    assert!(again.ready_to_dispatch.is_empty() && again.begin_unanswered.is_empty());
    assert_eq!(again.reconciled_without_dispatch, 1);
    assert_eq!(attempt_queue_state(&fx, expired.task_run_id).await, 1);
}

/// When Group A commits and Group B fails, `begin_attempt_batch` returns the
/// begun Group A items in `outcomes` and records the Group B items in
/// `unbegun` so Group A still runs and Group B stays claimed without spending
/// an attempt.
#[tokio::test]
async fn a_failed_group_b_keeps_committed_group_a_items_and_records_group_b_unbegun() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let mut sent_ids = Vec::new();
    for payload in [b"group-a-item".as_slice(), b"group-b-item"] {
        let prepared = prepare_plain_send(
            &fx,
            "plain_task",
            payload,
            3,
            None,
            TaskSendDue::Immediate,
            None,
        )
        .await;
        match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send task")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => sent_ids.push(task_run_id),
            other => panic!("expected Sent, got {other:?}"),
        }
    }
    let (first, second) = (sent_ids[0], sent_ids[1]);
    let wf_run_id = Uuid::new_v4();
    sql::query(
        "UPDATE horsies.horsies_attempt_queue \
         SET origin = 4, workflow_run_id = $1 \
         WHERE task_run_id = $2",
    )
    .bind(wf_run_id)
    .bind(second)
    .execute(&fx.pool)
    .await
    .expect("mark second attempt as workflow-origin Group B");

    let (route_id, queue_id) = route_for_queue_mode(&fx, "default", ExecutionMode::Isolated).await;
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim both")
    .claimed;
    let group_a = claimed
        .iter()
        .find(|c| c.task_run_id == first)
        .expect("group A claimed");
    let group_b = claimed
        .iter()
        .find(|c| c.task_run_id == second)
        .expect("group B claimed");
    assert_eq!(group_b.origin, 4);
    assert_eq!(group_b.workflow_run_id, Some(wf_run_id));

    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;
    // Group A runs in autocommit (no COMMIT); Group B runs in a transaction and hits this reset.
    proxy.arm_reset_before_next_commit();
    let result = begin_attempt_batch(
        &proxy_pool,
        StatementLog::Off,
        fx.ids.worker_id,
        &[
            BeginAttemptItem::from_claimed(group_a, None),
            BeginAttemptItem::from_claimed(group_b, None),
        ],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("Group B failure after Group A commit returns BeginBatchResult");
    proxy_pool.close();

    assert_eq!(proxy.intercepted_before_commits(), 1);
    assert!(matches!(
        result.outcomes.get(&first),
        Some(BeginAttemptOutcome::Begun { .. })
    ));
    assert!(!result.outcomes.contains_key(&second));
    match &result.unbegun {
        UnbegunClassification::Failed(failures) => {
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].not_classified, vec![second]);
            assert!(matches!(failures[0].cause, BrokerError::Statement(_)));
        }
        UnbegunClassification::Complete => panic!("Group B failure must be recorded in unbegun"),
    }
    assert_eq!(attempt_queue_state(&fx, first).await, 3);
    assert_eq!(attempt_queue_state(&fx, second).await, 2);
}

// ===========================================================================
// 2. Lost end reply & reset_peer on 64-item unified end batch
// ===========================================================================

#[tokio::test]
async fn fault_lost_end_batch_reply_reset_peer_reconciles_once() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let capped_queue_id = fx.ids.queues["capped"];
    let free_permits_before: i64 = sql::query_scalar(
        "SELECT coalesce(sum(s.free), 0)::bigint \
         FROM horsies.horsies_queue_permit_stripes s \
         JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
         WHERE p.kind = 1 AND p.queue_id = $1",
    )
    .bind(capped_queue_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read initial capped queue permits");
    assert_eq!(free_permits_before, 4);

    // Send 3 runs on `capped_limited_task` (capped queue + `wait_whole` max_open = 2):
    // 2 hold run-limit places + queue permits, 1 parks in state = 6 waiting for a place.
    let whole_limit = DeclaredRunLimitBinding::whole("wait_whole");
    let mut limited_ids = Vec::new();
    for i in 0..3 {
        let p = prepare_plain_send(
            &fx,
            "capped_limited_task",
            format!("lim-{i}").as_bytes(),
            2,
            None,
            TaskSendDue::Immediate,
            Some(whole_limit.clone()),
        )
        .await;
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p,
            SendMode::Fresh,
        )
        .await
        .expect("send limited task");
        match ans.item {
            SendItemOutcome::Sent {
                task_run_id, limit, ..
            } => {
                if i < 2 {
                    assert!(matches!(limit, SendLimitDisposition::HoldsPlace { .. }));
                } else {
                    assert!(matches!(
                        limit,
                        SendLimitDisposition::WaitingForPlace { .. }
                    ));
                }
                limited_ids.push(task_run_id);
            }
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    // Claim & begin the 2 admitted `capped_limited_task` runs.
    let (capped_route_id, _) = route_for_queue_mode(&fx, "capped", ExecutionMode::Isolated).await;
    let claimed_capped = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: capped_route_id,
                queue_id: capped_queue_id,
                queue_priority: 30,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim capped limited runs");
    assert_eq!(claimed_capped.claimed.len(), 2);
    let begin_capped: Vec<BeginAttemptItem> = claimed_capped
        .claimed
        .iter()
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_capped,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin capped runs");

    // Verify 2 permits were taken from capped queue.
    let free_permits_during: i64 = sql::query_scalar(
        "SELECT coalesce(sum(s.free), 0)::bigint \
         FROM horsies.horsies_queue_permit_stripes s \
         JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
         WHERE p.kind = 1 AND p.queue_id = $1",
    )
    .bind(capped_queue_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read permits during run");
    assert_eq!(free_permits_during, 2);

    // Send, claim & begin 62 additional `plain_task` runs for a full 64-item unified batch.
    let mut fences: Vec<AttemptFence> = claimed_capped
        .claimed
        .iter()
        .map(|c| AttemptFence {
            task_run_id: c.task_run_id,
            worker_id: fx.ids.worker_id,
            claim_generation: c.claim_generation,
            attempt: c.attempt,
        })
        .collect();
    let now = fx.db_now().await;
    let now_micros = now.timestamp_millis();
    let mut plain_batch_items = Vec::with_capacity(62);
    for i in 0..62 {
        let id = crate::core::history::identity::uuid7::mint_task_id_at(now_micros).unwrap();
        plain_batch_items.push(TaskSendItem {
            task_run_id: Some(id),
            task_name: "plain_task".to_owned(),
            queue_override: None,
            plain_input: format!("end-batch-{i}").into_bytes(),
            priority: 50,
            priority_source: OptionSource::Definition,
            max_attempts: 3,
            retention_class_id: fx.period_14d_class,
            retention_source: OptionSource::Definition,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
            sent_at: Some(now),
        });
    }
    let prepared_batch = prepare_task_send_batch(
        &TaskSendBatch::new(plain_batch_items),
        &PrepareSendConfig::default(),
    )
    .expect("prepare 62-item batch");
    let _ = send_task_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared_batch,
        SendMode::Fresh,
    )
    .await
    .expect("send 62-item batch");

    let (default_route_id, default_queue_id) =
        route_for_queue_mode(&fx, "default", ExecutionMode::Isolated).await;
    let claimed_plain = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: default_route_id,
                queue_id: default_queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(64),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim 62 plain tasks");
    assert_eq!(claimed_plain.claimed.len(), 62);
    let begin_plain: Vec<BeginAttemptItem> = claimed_plain
        .claimed
        .iter()
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_plain,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin 62 plain tasks");
    for c in &claimed_plain.claimed {
        fences.push(AttemptFence {
            task_run_id: c.task_run_id,
            worker_id: fx.ids.worker_id,
            claim_generation: c.claim_generation,
            attempt: c.attempt,
        });
    }
    assert_eq!(fences.len(), END_BATCH_MAXIMUM);

    // Mix terminal completions (0..54, incl. the 2 capped+limited runs) and retries (54..64).
    let end_items: Vec<EndTaskRunItem> = fences
        .iter()
        .copied()
        .enumerate()
        .map(|(i, fence)| {
            if i < 54 {
                EndTaskRunItem::worker_completed(
                    fence,
                    fx.period_14d_class,
                    Some(format!("done-{i}").into_bytes()),
                )
            } else {
                EndTaskRunItem::worker_failed(
                    fence,
                    fx.period_14d_class,
                    SeatEndCode::BodyEnded,
                    None,
                    "CUSTOM_TRANSIENT",
                    Some(format!("retry-{i}")),
                    None,
                    Some(EndTaskRunRetry {
                        delay: Duration::from_secs(1),
                        retry_route_id: None,
                        next_suspect_count: None,
                    }),
                )
            }
        })
        .collect();

    // Send 64-item unified end batch through proxy armed to drop the post-COMMIT reply.
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;
    proxy.arm_reset_next_commit_reply();

    let first_err = end_task_run_batch(
        &proxy_pool,
        StatementLog::Off,
        None,
        &end_items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect_err("lost commit reply on end batch must return OutcomeUnknown");
    assert!(
        matches!(
            &first_err,
            TerminalizationError::Broker(BrokerError::Statement(f)) if is_outcome_unknown_statement(f)
        ),
        "expected OutcomeUnknown on end batch, got {first_err:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    // Resend the EXACT same 64-item end batch -> every item must reconcile AlreadyApplied
    // with horsies_commit_waits_for_replication() invoked.
    let replay = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &end_items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("replay 64-item end batch succeeds");
    assert!(replay.waited_for_replication);
    assert!(!replay.emitted_notices);
    assert_eq!(replay.results.len(), END_BATCH_MAXIMUM);
    for (i, (_, outcome)) in replay.results.iter().enumerate() {
        assert!(
            matches!(outcome, EndTaskRunItemOutcome::AlreadyApplied { .. }),
            "item {i} must reconcile AlreadyApplied, got {outcome:?}"
        );
    }

    // Zero duplicate end or superseded rows.
    let ends_count: i64 = sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_run_ends")
        .fetch_one(&fx.pool)
        .await
        .expect("count ends");
    let sup_count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts")
            .fetch_one(&fx.pool)
            .await
            .expect("count superseded");
    assert_eq!(ends_count, 54);
    assert_eq!(sup_count, 10);

    // Queue permits returned EXACTLY ONCE (not double-returned on replay).
    let free_permits_after: i64 = sql::query_scalar(
        "SELECT coalesce(sum(s.free), 0)::bigint \
         FROM horsies.horsies_queue_permit_stripes s \
         JOIN horsies.horsies_queue_permit_pools p ON p.pool_id = s.pool_id \
         WHERE p.kind = 1 AND p.queue_id = $1",
    )
    .bind(capped_queue_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read permits after replay");
    assert_eq!(free_permits_after, free_permits_before);

    // Run-limit waiter (limited_ids[2]) promoted EXACTLY ONCE to state = 1, holders = 1.
    let waiter_state: i16 =
        sql::query_scalar("SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
            .bind(limited_ids[2])
            .fetch_one(&fx.pool)
            .await
            .expect("read promoted waiter state");
    assert_eq!(waiter_state, 1);

    let (holders, waiters, places): (i32, i32, i32) = sql::query_as(
        "SELECT holders, waiters, places FROM horsies.horsies_run_limit_keys WHERE run_limit_id = $1",
    )
    .bind(fx.ids.run_limits["wait_whole"])
    .fetch_one(&fx.pool)
    .await
    .expect("read run limit key counts");
    assert_eq!((holders, waiters, places), (1, 0, 2));

    // Stale claim generation against an ended run is classified LostClaim.
    let mut stale_fence = fences[0];
    stale_fence.claim_generation -= 1;
    let stale_item = EndTaskRunItem::worker_completed(stale_fence, fx.period_14d_class, None);
    let stale_res = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[stale_item],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("stale end classified cleanly");
    assert!(matches!(
        stale_res.results[0].1,
        EndTaskRunItemOutcome::LostClaim { ended_at: Some(_) }
    ));
    proxy_pool.close();
}

// ===========================================================================
// 3. Solo-at-once shared child death & reused-child fresh-process confirmation
// ===========================================================================

#[tokio::test]
async fn fault_solo_at_once_shared_child_death_and_reused_fresh_process_confirmation() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let task_name_id = fx.ids.task_names["shared_task"];
    let (isolated_route_id, default_queue_id) =
        route_for_queue_mode(&fx, "default", ExecutionMode::Isolated).await;

    // Start 3 co-tenants (1 culprit + 2 innocents) on the SharedAsync route.
    let (culprit_fence, _) = send_and_claim_begin(
        &fx,
        "shared_task",
        "default",
        ExecutionMode::SharedAsync,
        b"culprit",
        3,
    )
    .await;
    let (innocent_a_fence, _) = send_and_claim_begin(
        &fx,
        "shared_task",
        "default",
        ExecutionMode::SharedAsync,
        b"innocent-a",
        3,
    )
    .await;
    let (innocent_b_fence, _) = send_and_claim_begin(
        &fx,
        "shared_task",
        "default",
        ExecutionMode::SharedAsync,
        b"innocent-b",
        3,
    )
    .await;

    let occupants = vec![
        ChildOccupantFacts {
            task_run_id: culprit_fence.task_run_id,
            task_name_id,
            task_name: "shared_task".to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        },
        ChildOccupantFacts {
            task_run_id: innocent_a_fence.task_run_id,
            task_name_id,
            task_name: "shared_task".to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        },
        ChildOccupantFacts {
            task_run_id: innocent_b_fence.task_run_id,
            task_name_id,
            task_name: "shared_task".to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        },
    ];

    let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
    let cls = classify_child_exit(
        ExecutionMode::SharedAsync,
        0,
        ChildExitTrigger::UnexpectedDeath {
            exit_facts: sigsegv,
        },
        &occupants,
    );
    assert_eq!(cls.verdicts.len(), 3);
    let incident_draft = cls
        .incident
        .expect("shared death with 3 suspects emits incident");
    assert_eq!(incident_draft.suspect_count, 3);

    // Persist incident row + kind-9 feed event atomically in PostgreSQL.
    let recorded = record_child_process_incident(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &incident_draft,
    )
    .await
    .expect("record shared child incident");

    let inc_suspects: i16 = sql::query_scalar(
        "SELECT suspect_count FROM horsies.horsies_child_process_incidents WHERE incident_id = $1",
    )
    .bind(recorded.incident_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read persisted incident");
    assert_eq!(inc_suspects, 3);

    // Feed pending row contains kind-9 packed incident event (bytes 0..2 big-endian int2 = 9).
    let kind9_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_feed_pending \
         WHERE get_byte(events, 0) = 0 AND get_byte(events, 1) = 9",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("check kind-9 feed event");
    assert_eq!(kind9_count, 1);

    // Retry all 3 suspects solo onto the ISOLATED route (zero local splits).
    let fences = [culprit_fence, innocent_a_fence, innocent_b_fence];
    let mut retry_items = Vec::with_capacity(3);
    for (fence, verdict) in fences.into_iter().zip(&cls.verdicts) {
        assert_eq!(verdict.seat_end, SeatEndCode::LostWithSharedChildProcess);
        assert!(!verdict.blamed);
        assert_eq!(
            verdict.routing,
            SoloProbationDecision::IsolatedOnce {
                next_suspect_count: 1
            }
        );
        retry_items.push(EndTaskRunItem::worker_failed(
            fence,
            fx.period_14d_class,
            verdict.seat_end,
            Some(verdict.exit_facts),
            verdict.built_in_code.as_str(),
            Some("shared child died".to_owned()),
            None,
            Some(EndTaskRunRetry {
                delay: Duration::ZERO,
                retry_route_id: Some(isolated_route_id),
                next_suspect_count: Some(1),
            }),
        ));
    }

    let retried = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &retry_items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("retry all 3 suspects onto ISOLATED route");
    assert!(retried.results.iter().all(|(_, o)| o.is_retry()));

    // Claim all 3 solo attempts on ISOLATED route and begin them.
    let claimed_iso = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: isolated_route_id,
                queue_id: default_queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim isolated solo retries");
    assert_eq!(claimed_iso.claimed.len(), 3);
    assert!(claimed_iso
        .claimed
        .iter()
        .all(|c| c.attempt == 2 && c.suspect_count == 1));

    let begin_iso: Vec<BeginAttemptItem> = claimed_iso
        .claimed
        .iter()
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &begin_iso,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin isolated retries");

    // Both innocent co-tenants finish cleanly solo on ISOLATED (zero second innocent kills!).
    let innocent_ends: Vec<EndTaskRunItem> = claimed_iso
        .claimed
        .iter()
        .filter(|c| c.task_run_id != culprit_fence.task_run_id)
        .map(|c| {
            EndTaskRunItem::worker_completed(
                AttemptFence {
                    task_run_id: c.task_run_id,
                    worker_id: fx.ids.worker_id,
                    claim_generation: c.claim_generation,
                    attempt: c.attempt,
                },
                fx.period_14d_class,
                Some(b"innocent-ok".to_vec()),
            )
        })
        .collect();
    let innocent_res = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &innocent_ends,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("innocent co-tenants complete cleanly");
    assert_eq!(innocent_res.results.len(), 2);

    // Culprit dies alone in a REUSED isolated child (`occupants_done = 5`) -> code 16,
    // not blamed immediately, requires fresh-process confirmation on attempt 3!
    let culprit_att2 = claimed_iso
        .claimed
        .iter()
        .find(|c| c.task_run_id == culprit_fence.task_run_id)
        .expect("culprit attempt 2");
    let reused_cls = classify_child_exit(
        ExecutionMode::Isolated,
        5,
        ChildExitTrigger::UnexpectedDeath {
            exit_facts: sigsegv,
        },
        &[ChildOccupantFacts {
            task_run_id: culprit_att2.task_run_id,
            task_name_id,
            task_name: "shared_task".to_owned(),
            attempt: 2,
            max_attempts: 3,
            current_suspect_count: 1,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        }],
    );
    assert!(reused_cls.incident.is_none());
    let reused_verdict = &reused_cls.verdicts[0];
    assert_eq!(
        reused_verdict.seat_end,
        SeatEndCode::LostInReusedChildProcess
    );
    assert_eq!(reused_verdict.seat_end.to_db_code(), 16);
    assert!(!reused_verdict.blamed);
    assert_eq!(
        reused_verdict.routing,
        SoloProbationDecision::IsolatedFreshConfirmation {
            next_suspect_count: 1
        }
    );

    let retry_att3 = EndTaskRunItem::worker_failed(
        AttemptFence {
            task_run_id: culprit_att2.task_run_id,
            worker_id: fx.ids.worker_id,
            claim_generation: culprit_att2.claim_generation,
            attempt: 2,
        },
        fx.period_14d_class,
        reused_verdict.seat_end,
        Some(reused_verdict.exit_facts),
        reused_verdict.built_in_code.as_str(),
        Some("reused child died; awaiting fresh confirmation".to_owned()),
        None,
        Some(EndTaskRunRetry {
            delay: Duration::ZERO,
            retry_route_id: Some(isolated_route_id),
            next_suspect_count: Some(1),
        }),
    );
    let r3 = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[retry_att3],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("enqueue attempt 3 for fresh confirmation");
    assert!(r3.results[0].1.is_retry());

    // Claim & begin attempt 3 in a FRESH isolated child (`occupants_done = 0`); dies again ->
    // confirmed culprit (`ended_how = 8`, `blamed = true`, `ConfirmedIsolatedForLife`).
    let claimed_att3 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: isolated_route_id,
                queue_id: default_queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim attempt 3");
    let c3 = &claimed_att3.claimed[0];
    assert_eq!(c3.attempt, 3);
    assert_eq!(c3.suspect_count, 1);
    // The stored seat end of attempt 2 is what makes any worker start
    // attempt 3 alone in a fresh isolated child.
    let att3_input = read_task_run_inputs(
        &fx.core,
        StatementLog::Off,
        &[TaskRunInputKey::of_claimed(c3)],
    )
    .await
    .expect("read the input of attempt 3");
    assert_eq!(
        att3_input.found[&c3.task_run_id].replaced_attempt,
        ReplacedAttempt::Ended {
            seat_end: SeatEndCode::LostInReusedChildProcess
        }
    );
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(c3, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin attempt 3");

    let fresh_cls = classify_child_exit(
        ExecutionMode::Isolated,
        0,
        ChildExitTrigger::UnexpectedDeath {
            exit_facts: sigsegv,
        },
        &[ChildOccupantFacts {
            task_run_id: c3.task_run_id,
            task_name_id,
            task_name: "shared_task".to_owned(),
            attempt: 3,
            max_attempts: 3,
            current_suspect_count: 2,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        }],
    );
    let fresh_verdict = &fresh_cls.verdicts[0];
    assert_eq!(
        fresh_verdict.seat_end,
        SeatEndCode::CrashedAloneInFreshChildProcess
    );
    assert_eq!(fresh_verdict.seat_end.to_db_code(), 8);
    assert!(fresh_verdict.blamed);
    assert!(matches!(
        fresh_verdict.routing,
        SoloProbationDecision::IsolatedForLife { .. }
    ));

    let final_end = EndTaskRunItem::worker_failed(
        AttemptFence {
            task_run_id: c3.task_run_id,
            worker_id: fx.ids.worker_id,
            claim_generation: c3.claim_generation,
            attempt: 3,
        },
        fx.period_14d_class,
        fresh_verdict.seat_end,
        Some(fresh_verdict.exit_facts),
        fresh_verdict.built_in_code.as_str(),
        Some("confirmed crash in fresh isolated child".to_owned()),
        None,
        None,
    );
    let ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[final_end],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("persist confirmed crash terminal end");
    assert!(matches!(
        ended.results[0].1,
        EndTaskRunItemOutcome::Applied {
            next_attempt: None,
            ..
        }
    ));

    let (ended_how, final_attempt, outcome): (i16, i16, i16) = sql::query_as(
        "SELECT ended_how, final_attempt, outcome FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
    )
    .bind(c3.task_run_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read culprit end row");
    assert_eq!(
        (ended_how, final_attempt, outcome),
        (8, 3, RunEndKind::Failed.to_db_code())
    );
}

// ===========================================================================
// 5. Separate app-DB outbox relay crash recovery & non-blocking call lock
// ===========================================================================

#[tokio::test]
async fn fault_separate_app_db_outbox_relay_crash_recovery_and_call_lock() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    // Spin up a genuine separate PostgreSQL database for the app outbox.
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 4);
    let app_db_name = AppDatabaseName::parse("orders_app").expect("valid app db name");
    let outbox = AppOutbox::in_public_schema_without_notice(app_db_name.clone());

    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install horsies_app_outbox");
    verify_separate_app_database(&fx.core, &app_pool, &outbox, StatementLog::Off)
        .await
        .expect("app DB is distinct from horsies DB");

    let prepared = prepare_plain_send(
        &fx,
        "plain_task",
        b"outbox-order-42",
        2,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let expected_run_id = prepared.task_run_id;

    // Open a caller transaction on the separate app DB (acquires shared lock 1213354830).
    let deadline = app_pool.caller_work_deadline();
    let mut app_conn = app_pool
        .checkout_before(crate::db::CheckoutClass::Batch, deadline)
        .await
        .expect("checkout app DB conn");
    let mut app_tx = app_conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin app DB tx");

    let deferred = outbox_send_in_tx(
        &mut app_tx,
        StatementLog::Off,
        &outbox,
        &prepared,
        FIXTURE_RETENTION,
        deadline,
    )
    .await
    .expect("insert row into horsies_app_outbox");

    // While caller tx is STILL OPEN: call_answer_outbox MUST return NotCommittedYet without blocking!
    let probe_start = Instant::now();
    let open_answer =
        call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &deferred)
            .await
            .expect("probe open outbox tx");
    assert_eq!(open_answer, CallAnswerOutcome::NotCommittedYet);
    assert!(
        probe_start.elapsed() < Duration::from_secs(2),
        "call_answer_outbox must never block on open app-DB transaction"
    );

    // Commit the caller's app-DB transaction -> before relay runs, answer is NotYetApplied.
    app_tx.commit(deadline).await.expect("commit app DB tx");
    drop(app_conn);

    let pre_relay = call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &deferred)
        .await
        .expect("probe committed outbox before relay");
    assert_eq!(pre_relay, CallAnswerOutcome::NotYetApplied);

    // Simulate worker crash RIGHT AFTER committing horsies_caller_commands (state = 2)
    // on the horsies DB and BEFORE deleting the row from app-DB horsies_app_outbox.
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_horsies = proxy.open_warm_pool(fx.pool.url()).await;

    let pending_rows = fetch_app_outbox_page(
        &app_pool,
        &outbox,
        StatementLog::Off,
        PassPosition::Start,
        10,
    )
    .await
    .expect("fetch outbox row")
    .into_rows();
    assert_eq!(pending_rows.len(), 1);

    proxy.arm_reset_next_commit_reply();
    let crashed = apply_outbox_row_to_horsies(
        &proxy_horsies,
        (&app_pool, &outbox),
        StatementLog::Off,
        None,
        None,
        &pending_rows[0],
    )
    .await
    .expect_err("simulated crash after horsies commit must fail with OutcomeUnknown");
    assert!(
        matches!(
            &crashed,
            crate::worker::relay::RelayError::Broker(BrokerError::Statement(f))
                if is_outcome_unknown_statement(f)
        ),
        "expected OutcomeUnknown on crashed relay apply, got {crashed:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    // Verify crash state: horsies DB already committed state = 2 + 1 task run,
    // while app DB STILL holds the undeleted horsies_app_outbox row!
    let cmd_state: i16 = sql::query_scalar(
        "SELECT state FROM horsies.horsies_caller_commands WHERE command_id = $1",
    )
    .bind(deferred.command_id)
    .fetch_one(&fx.pool)
    .await
    .expect("caller command committed");
    assert_eq!(cmd_state, 2);

    let still_in_app_outbox: i64 = app_db
        .client()
        .query_one("SELECT count(*) FROM horsies_app_outbox", &[])
        .await
        .expect("count app outbox")
        .get(0);
    assert_eq!(still_in_app_outbox, 1);

    // Second relay run recovers cleanly: sees state = 2 on horsies DB, deletes app-DB row
    // idempotently, and creates ZERO duplicate task runs!
    let recovery_report = relay_app_outbox(
        &fx.core,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        None,
        10,
    )
    .await
    .expect("second relay pass recovers cleanly");
    assert_eq!(recovery_report.already_applied_cleaned, 1);
    assert_eq!(recovery_report.applied, 0);

    let remaining_app_outbox: i64 = app_db
        .client()
        .query_one("SELECT count(*) FROM horsies_app_outbox", &[])
        .await
        .expect("count app outbox after recovery")
        .get(0);
    assert_eq!(remaining_app_outbox, 0);

    let task_run_count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE id = $1")
            .bind(expected_run_id)
            .fetch_one(&fx.pool)
            .await
            .expect("count task runs");
    assert_eq!(task_run_count, 1);

    let final_answer =
        call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &deferred)
            .await
            .expect("call_answer_outbox after recovery");
    assert_eq!(
        final_answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
            task_run_id: expected_run_id,
        })
    );

    proxy_horsies.close();
    app_pool.close();
    app_db.drop().await;
}

// ===========================================================================
// 6. Synchronous live output chunk fence loss & duplicate seq retry
// ===========================================================================

#[tokio::test]
async fn fault_sync_live_output_chunk_lost_reply_duplicate_seq_and_stale_fence() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let (fence1, route_id) = send_and_claim_begin(
        &fx,
        "plain_task",
        "default",
        ExecutionMode::Isolated,
        b"streaming-task",
        3,
    )
    .await;

    // 1. Inject post-commit TCP reset on seq = 1 append -> retry returns AlreadyWritten!
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;

    let chunk1_req = AppendOutputChunkRequest {
        fence: fence1,
        retention_class_id: fx.period_14d_class,
        seq: 1,
        data: b"chunk-one-12345".to_vec(), // 15 bytes
        codec_root: crate::core::value_codec::CodecRoot::task_run(fence1.task_run_id),
    };
    proxy.arm_reset_next_commit_reply();
    let lost = append_output_chunk(&proxy_pool, StatementLog::Off, &chunk1_req, None)
        .await
        .expect_err("lost commit reply on output chunk must fail with OutcomeUnknown");
    assert!(
        matches!(
            &lost,
            crate::broker::output_chunks::OutputChunkError::Broker(BrokerError::Statement(f))
                if is_outcome_unknown_statement(f)
        ),
        "expected OutcomeUnknown on chunk 1, got {lost:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    // Retry identical seq = 1 -> idempotent AlreadyWritten with stored bytes_through = 16 (1-byte codec header + 15 bytes).
    let retry1 = append_output_chunk(&fx.core, StatementLog::Off, &chunk1_req, None)
        .await
        .expect("idempotent seq 1 retry");
    assert!(matches!(
        retry1,
        AppendOutputOutcome::AlreadyWritten {
            seq: 1,
            bytes_through: 16,
            kind: OutputChunkKind::Chunk,
            ..
        }
    ));

    // Append seq = 2 (20 plain bytes = 21 stored bytes) -> cumulative bigint bytes_through = 37.
    let chunk2 = append_output_chunk(
        &fx.core,
        StatementLog::Off,
        &AppendOutputChunkRequest {
            fence: fence1,
            retention_class_id: fx.period_14d_class,
            seq: 2,
            data: b"second-chunk-0123456".to_vec(),
            codec_root: crate::core::value_codec::CodecRoot::task_run(fence1.task_run_id),
        },
        None,
    )
    .await
    .expect("append chunk 2");
    assert!(matches!(
        chunk2,
        AppendOutputOutcome::Appended {
            seq: 2,
            bytes_through: 37,
            kind: OutputChunkKind::Chunk,
            ..
        }
    ));

    // 2. Lose lease / retry onto attempt 2 with a new claim generation.
    let retry_att1 = EndTaskRunItem::worker_failed(
        fence1,
        fx.period_14d_class,
        SeatEndCode::WorkerLost,
        None,
        BuiltInCode::AttemptLostWithWorker.as_str(),
        Some("lease lost".to_owned()),
        None,
        Some(EndTaskRunRetry {
            delay: Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    );
    let r = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[retry_att1],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("retry onto attempt 2");
    assert!(r.results[0].1.is_retry());

    let claimed2 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: fx.ids.queues["default"],
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim attempt 2");
    let c2 = &claimed2.claimed[0];
    assert_eq!(c2.attempt, 2);
    assert!(c2.claim_generation > fence1.claim_generation);
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(c2, None)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin attempt 2");

    // 3. Stale attempt 1 fence is REFUSED on both chunk append and end marker!
    let stale_chunk = append_output_chunk(
        &fx.core,
        StatementLog::Off,
        &AppendOutputChunkRequest {
            fence: fence1,
            retention_class_id: fx.period_14d_class,
            seq: 3,
            data: b"stale-bytes".to_vec(),
            codec_root: crate::core::value_codec::CodecRoot::task_run(fence1.task_run_id),
        },
        None,
    )
    .await
    .expect("stale fence check");
    assert_eq!(stale_chunk, AppendOutputOutcome::AttemptNotRunning);

    let stale_end = append_output_end_marker(
        &fx.core,
        StatementLog::Off,
        &AppendOutputEndRequest {
            fence: fence1,
            retention_class_id: fx.period_14d_class,
            seq: 3,
        },
    )
    .await
    .expect("stale end marker check");
    assert_eq!(stale_end, AppendOutputOutcome::AttemptNotRunning);

    // 4. New attempt 2 writes its own chunk + end marker cleanly.
    let fence2 = AttemptFence {
        task_run_id: c2.task_run_id,
        worker_id: fx.ids.worker_id,
        claim_generation: c2.claim_generation,
        attempt: 2,
    };
    let a2_c1 = append_output_chunk(
        &fx.core,
        StatementLog::Off,
        &AppendOutputChunkRequest {
            fence: fence2,
            retention_class_id: fx.period_14d_class,
            seq: 1,
            data: b"attempt2!!".to_vec(),
            codec_root: crate::core::value_codec::CodecRoot::task_run(fence2.task_run_id),
        },
        None,
    )
    .await
    .expect("attempt 2 chunk 1");
    assert!(matches!(
        a2_c1,
        AppendOutputOutcome::Appended {
            seq: 1,
            bytes_through: 11,
            kind: OutputChunkKind::Chunk,
            ..
        }
    ));
    let a2_end = append_output_end_marker(
        &fx.core,
        StatementLog::Off,
        &AppendOutputEndRequest {
            fence: fence2,
            retention_class_id: fx.period_14d_class,
            seq: 2,
        },
    )
    .await
    .expect("attempt 2 end marker");
    assert!(matches!(
        a2_end,
        AppendOutputOutcome::Appended {
            seq: 2,
            bytes_through: 11,
            kind: OutputChunkKind::EndMarker,
            ..
        }
    ));

    // Read back both attempts from the leaf table and verify exact bytes_through + contents.
    let page1 = read_output_chunks(
        &fx.core,
        StatementLog::Off,
        &ReadOutputChunksRequest::new(fence1.task_run_id, fx.period_14d_class, 1, 0),
        None,
    )
    .await
    .expect("read attempt 1 chunks");
    match page1 {
        ReadOutputOutcome::Chunks {
            chunks,
            attempt_ended,
            ..
        } => {
            assert_eq!(chunks.len(), 2);
            assert_eq!(chunks[0].bytes_through, 16);
            assert_eq!(chunks[1].bytes_through, 37);
            assert_eq!(
                chunks[0].data,
                OutputChunkData::Decoded(b"chunk-one-12345".to_vec())
            );
            assert!(attempt_ended);
        }
        other => panic!("expected Chunks for attempt 1, got {other:?}"),
    }

    let page2 = read_output_chunks(
        &fx.core,
        StatementLog::Off,
        &ReadOutputChunksRequest::new(fence2.task_run_id, fx.period_14d_class, 2, 0),
        None,
    )
    .await
    .expect("read attempt 2 chunks");
    match page2 {
        ReadOutputOutcome::Chunks { chunks, .. } => {
            assert_eq!(chunks.len(), 2);
            assert_eq!(chunks[0].bytes_through, 11);
            assert_eq!(chunks[1].data, OutputChunkData::EndMarker);
            assert_eq!(chunks[1].bytes_through, 11);
        }
        other => panic!("expected Chunks for attempt 2, got {other:?}"),
    }

    proxy_pool.close();
}

// ===========================================================================
// 7. Run-limit WAIT/REFUSE concurrency + state-7 arrival + set_max_open grow
// ===========================================================================

#[tokio::test]
async fn fault_run_limit_wait_refuse_concurrency_state7_arrival_and_grow_pass() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let concurrent_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 10));

    // Part A: 8 concurrent sends against `refuse_whole` (max_open = 1, REFUSE).
    // Exactly 1 admits; 7 refuse with RunLimitFull and write zero rows.
    let barrier_a = Arc::new(Barrier::new(8));
    let mut handles_a = Vec::with_capacity(8);
    for i in 0..8 {
        let prepared = prepare_plain_send(
            &fx,
            "refuse_whole_task",
            format!("refuse-race-{i}").as_bytes(),
            1,
            None,
            TaskSendDue::Immediate,
            Some(DeclaredRunLimitBinding::whole("refuse_whole")),
        )
        .await;
        let pool = Arc::clone(&concurrent_pool);
        let b = Arc::clone(&barrier_a);
        handles_a.push(tokio::spawn(async move {
            let _ = b.wait().await;
            send_task(
                &pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
        }));
    }
    let mut admitted_refuse = 0usize;
    let mut refused_full = 0usize;
    for h in handles_a {
        match h.await.expect("join refuse task") {
            Ok(ans) => {
                assert!(matches!(
                    ans.item,
                    SendItemOutcome::Sent {
                        limit: SendLimitDisposition::HoldsPlace { .. },
                        ..
                    }
                ));
                admitted_refuse += 1;
            }
            Err(SendTaskError::RunLimitFull { .. }) => refused_full += 1,
            Err(other) => panic!("unexpected refuse race error: {other:?}"),
        }
    }
    assert_eq!(admitted_refuse, 1);
    assert_eq!(refused_full, 7);

    let refuse_rows: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE task_name_id = $1")
            .bind(fx.ids.task_names["refuse_whole_task"])
            .fetch_one(&fx.pool)
            .await
            .expect("count refuse_whole task runs");
    assert_eq!(refuse_rows, 1, "refused sends must write zero rows");

    // Part B: 6 concurrent sends against `wait_whole` (max_open = 2, WAIT).
    // Exactly 2 admit (state = 1) and 4 queue as waiters (state = 6).
    let barrier_b = Arc::new(Barrier::new(6));
    let mut handles_b = Vec::with_capacity(6);
    for i in 0..6 {
        let prepared = prepare_plain_send(
            &fx,
            "wait_whole_task",
            format!("wait-race-{i}").as_bytes(),
            1,
            None,
            TaskSendDue::Immediate,
            Some(DeclaredRunLimitBinding::whole("wait_whole")),
        )
        .await;
        let pool = Arc::clone(&concurrent_pool);
        let b = Arc::clone(&barrier_b);
        handles_b.push(tokio::spawn(async move {
            let _ = b.wait().await;
            send_task(
                &pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
        }));
    }
    let mut admitted_wait = 0usize;
    let mut queued_wait = 0usize;
    for h in handles_b {
        let ans = h
            .await
            .expect("join wait task")
            .expect("wait send succeeds");
        match ans.item {
            SendItemOutcome::Sent {
                limit: SendLimitDisposition::HoldsPlace { .. },
                ..
            } => admitted_wait += 1,
            SendItemOutcome::Sent {
                limit: SendLimitDisposition::WaitingForPlace { .. },
                ..
            } => queued_wait += 1,
            other => panic!("unexpected wait race outcome: {other:?}"),
        }
    }
    assert_eq!(admitted_wait, 2);
    assert_eq!(queued_wait, 4);

    // Record FIFO waiter arrival order before growing.
    let fifo_waiters: Vec<Uuid> = sql::query_scalar(
        "SELECT subject_id FROM horsies.horsies_run_limit_waiters \
         WHERE run_limit_id = $1 ORDER BY arrival_seq ASC",
    )
    .bind(fx.ids.run_limits["wait_whole"])
    .fetch_all(&fx.pool)
    .await
    .expect("read FIFO waiters");
    assert_eq!(fifo_waiters.len(), 4);

    // Part C: Delayed `refuse_delayed_task` (max_open = 1) enters state = 7, then settles via
    // `run_arrival_pass` (1 admitted -> state 1, 1 refused -> ended via horsies_end_task_run!).
    let due_future = fx.db_now().await + ChronoDuration::seconds(5);
    let mut delayed_ids = Vec::new();
    for i in 0..2 {
        let p = prepare_plain_send(
            &fx,
            "refuse_delayed_task",
            format!("state7-{i}").as_bytes(),
            1,
            None,
            TaskSendDue::At(due_future),
            Some(DeclaredRunLimitBinding::whole("refuse_delayed")),
        )
        .await;
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p,
            SendMode::Fresh,
        )
        .await
        .expect("send delayed limited task");
        match ans.item {
            SendItemOutcome::Sent {
                task_run_id,
                limit: SendLimitDisposition::ArrivesWhenDue { .. },
                ..
            } => delayed_ids.push(task_run_id),
            other => panic!("expected ArrivesWhenDue, got {other:?}"),
        }
    }
    let state7_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE task_run_id = ANY($1) AND state = 7",
    )
    .bind(&delayed_ids[..])
    .fetch_one(&fx.pool)
    .await
    .expect("count state 7");
    assert_eq!(state7_count, 2);

    let _ = fx.advance_clock(Duration::from_secs(10)).await;
    let arrival_report = run_arrival_pass(&fx.core, StatementLog::Off, 16)
        .await
        .expect("run state-7 arrival pass");
    assert_eq!(arrival_report.admitted_waiting, 1);
    assert_eq!(arrival_report.refused_ended, 1);

    let (refused_outcome, refused_by): (i16, i16) = sql::query_as(
        "SELECT outcome, ended_by FROM horsies.horsies_task_run_ends WHERE task_run_id = ANY($1)",
    )
    .bind(&delayed_ids[..])
    .fetch_one(&fx.pool)
    .await
    .expect("read state-7 refused end row");
    assert_eq!(refused_outcome, RunEndKind::Cancelled.to_db_code());
    assert_eq!(refused_by, 8);

    // Part D: `set_max_open` (2 -> 4) with lost commit reply via TCP proxy -> idempotent
    // `AlreadyApplied` repeat -> `run_grow_pass` promotes oldest 2 waiters in exact FIFO order!
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;

    let cmd_id = fx.mint_id_at_db_now().await;
    let req = SetMaxOpenRequest {
        command_id: cmd_id,
        limit_name: "wait_whole".to_owned(),
        new_max_open: 4,
        operator_reason: "scale limit up after backlog".to_owned(),
    };
    proxy.arm_reset_next_commit_reply();
    let set_err = set_max_open(&proxy_pool, StatementLog::Off, &req)
        .await
        .expect_err("lost commit reply on set_max_open");
    assert!(
        matches!(
            &set_err,
            crate::broker::run_limits::RunLimitError::OutcomeUnknown { .. }
        ),
        "expected OutcomeUnknown on set_max_open, got {set_err:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    let repeated = set_max_open(&fx.core, StatementLog::Off, &req)
        .await
        .expect("repeat set_max_open reconciles AlreadyApplied");
    assert!(matches!(
        repeated,
        SetMaxOpenOutcome::AlreadyApplied {
            old_max_open: 2,
            new_max_open: 4,
            current_max_open: 4,
            ..
        }
    ));

    let grow = run_grow_pass(&fx.core, StatementLog::Off, 16)
        .await
        .expect("run grow pass");
    assert_eq!(grow.waiters_promoted, 2);

    // Oldest 2 FIFO waiters promoted to state = 1; newer 2 remain state = 6!
    for promoted_id in &fifo_waiters[..2] {
        let st: i16 = sql::query_scalar(
            "SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(*promoted_id)
        .fetch_one(&fx.pool)
        .await
        .expect("read promoted waiter state");
        assert_eq!(
            st, 1,
            "FIFO waiter {promoted_id} must be promoted to state = 1"
        );
    }
    for still_waiting_id in &fifo_waiters[2..] {
        let st: i16 = sql::query_scalar(
            "SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        )
        .bind(*still_waiting_id)
        .fetch_one(&fx.pool)
        .await
        .expect("read remaining waiter state");
        assert_eq!(
            st, 6,
            "later waiter {still_waiting_id} must stay parked in state = 6"
        );
    }

    proxy_pool.close();
    concurrent_pool.close();
}

// ===========================================================================
// 8. Multi-scheduler lost-commit repeat on fire_schedule_slot & fire_schedule_now
// ===========================================================================

#[tokio::test]
async fn fault_multi_scheduler_lost_commit_repeat_slot_and_manual_fire() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let sched_input = CodeScheduleInput {
        name: "fault.every_minute".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: Some(40),
            deadline_after: None,
        },
        plain_input: br#"{"sched":1}"#.to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 3,
    };
    let synced = sync_code_schedules(&fx.core, StatementLog::Off, &[sched_input], None)
        .await
        .expect("sync schedule");
    assert_eq!(synced.upserted.len(), 1);

    let (schedule_name_id, slot1_time): (i32, chrono::DateTime<chrono::Utc>) = sql::query_as(
        "SELECT s.schedule_name_id, s.next_fire_at \
         FROM horsies.horsies_schedule_state s \
         JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = s.schedule_name_id \
         WHERE n.name = 'fault.every_minute'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("read schedule state");

    // Advance DB clock past slot 1 and race 4 concurrent schedulers behind a barrier.
    let now0 = fx.db_now().await;
    let delta1 = (slot1_time - now0).to_std().unwrap_or(Duration::ZERO) + Duration::from_secs(2);
    let _ = fx.advance_clock(delta1).await;

    let race_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 6));
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let pool = Arc::clone(&race_pool);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _ = b.wait().await;
            fire_schedule_slot(&pool, StatementLog::Off, None, schedule_name_id, 8).await
        }));
    }
    let mut fired_winners = 0usize;
    let mut not_due_losers = 0usize;
    for h in handles {
        match h
            .await
            .expect("join scheduler")
            .expect("scheduler tick succeeds")
        {
            FireScheduleSlotOutcome::Processed { slots, .. } => {
                assert_eq!(slots.len(), 1);
                assert!(matches!(slots[0], FireSlotOutcome::Fired { .. }));
                fired_winners += 1;
            }
            FireScheduleSlotOutcome::NotDueYet { .. } => not_due_losers += 1,
            other => panic!("unexpected concurrent fire outcome: {other:?}"),
        }
    }
    assert_eq!(fired_winners, 1);
    assert_eq!(not_due_losers, 3);

    // Advance +60s so slot 2 is due; fire through TCP fault proxy armed to drop COMMIT reply!
    let _ = fx.advance_clock(Duration::from_secs(60)).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;

    proxy.arm_reset_next_commit_reply();
    let lost_slot = fire_schedule_slot(&proxy_pool, StatementLog::Off, None, schedule_name_id, 8)
        .await
        .expect_err("lost commit reply on fire_schedule_slot");
    assert!(
        matches!(
            &lost_slot,
            crate::broker::schedules::ScheduleError::OutcomeUnknown { .. }
        ),
        "expected OutcomeUnknown on fire_schedule_slot, got {lost_slot:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    // Repeating fire_schedule_slot sees next_fire_at already advanced (NotDueYet), 0 duplicates!
    let repeat_slot = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule_name_id, 8)
        .await
        .expect("repeat fire_schedule_slot");
    assert!(matches!(
        repeat_slot,
        FireScheduleSlotOutcome::NotDueYet { .. }
    ));

    let runs_after_auto: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_runs WHERE schedule_name_id = $1",
    )
    .bind(schedule_name_id)
    .fetch_one(&fx.pool)
    .await
    .expect("count auto scheduled runs");
    assert_eq!(runs_after_auto, 2);

    // Manual fire (`fire_schedule_now`) on a future aligned pattern slot with lost COMMIT reply:
    // repeat with same command_id -> AlreadyApplied; second operator with new command_id -> AlreadyFired!
    let manual_slot = (slot1_time + ChronoDuration::seconds(600))
        .with_nanosecond(0)
        .unwrap();
    let manual_cmd_id = fx.mint_id_at_db_now().await;
    let manual_req = FireScheduleNowRequest {
        name: "fault.every_minute".to_owned(),
        fire_time: crate::broker::schedules::ScheduleFireTime::new(manual_slot)
            .expect("a fire time in whole microseconds"),
        command_id: manual_cmd_id,
        operator_reason: "manual backfill after outage".to_owned(),
    };

    warm_pool_connection(&proxy_pool).await;
    proxy.arm_reset_next_commit_reply();
    let lost_manual = fire_schedule_now(&proxy_pool, StatementLog::Off, None, &manual_req)
        .await
        .expect_err("lost commit reply on fire_schedule_now");
    assert!(
        matches!(
            &lost_manual,
            crate::broker::schedules::ScheduleError::OutcomeUnknown { .. }
        ),
        "expected OutcomeUnknown on fire_schedule_now, got {lost_manual:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 2);

    let reconciled_manual = fire_schedule_now(&fx.core, StatementLog::Off, None, &manual_req)
        .await
        .expect("repeat fire_schedule_now reconciles AlreadyApplied");
    let manual_run_id = match reconciled_manual {
        FireScheduleNowOutcome::AlreadyApplied { run, .. } => run.id(),
        other => panic!("expected AlreadyApplied on manual fire repeat, got {other:?}"),
    };

    let other_op_req = FireScheduleNowRequest {
        name: "fault.every_minute".to_owned(),
        fire_time: crate::broker::schedules::ScheduleFireTime::new(manual_slot)
            .expect("a fire time in whole microseconds"),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "second operator trying same slot".to_owned(),
    };
    let already_fired = fire_schedule_now(&fx.core, StatementLog::Off, None, &other_op_req)
        .await
        .expect("second operator sees AlreadyFired");
    assert!(matches!(
        already_fired,
        FireScheduleNowOutcome::AlreadyFired { run, .. } if run.id() == manual_run_id
    ));

    let total_sched_runs: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies.horsies_task_runs WHERE schedule_name_id = $1",
    )
    .bind(schedule_name_id)
    .fetch_one(&fx.pool)
    .await
    .expect("count total scheduled runs");
    assert_eq!(total_sched_runs, 3);

    proxy_pool.close();
    race_pool.close();
}

// ===========================================================================
// 9. Lost send & batch reply repair via opaque repeat text + concurrent key race
// ===========================================================================

#[tokio::test]
async fn fault_lost_send_and_batch_reply_repair_via_repeat_text() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;

    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let proxy_pool = proxy.open_warm_pool(fx.pool.url()).await;

    // Part A: Post-commit reset on keyed single send -> opaque OutcomeUnknownTaskSend text ->
    // repeat_task_send confirms first_call_committed = true (and works again AFTER task ends!).
    let key_a = SendOnce::new(format!("lost-send-key-{}", mint_task_id().unwrap()), 300).unwrap();
    let send_a = prepare_plain_send(
        &fx,
        "plain_task",
        b"lost-single-payload",
        2,
        Some(key_a),
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let expected_id_a = send_a.task_run_id;

    proxy.arm_reset_next_commit_reply();
    let err_a = send_task(
        &proxy_pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send_a,
        SendMode::Fresh,
    )
    .await
    .expect_err("post-commit reset on single send must return OutcomeUnknown");
    assert!(
        matches!(&err_a, SendTaskError::OutcomeUnknown { .. }),
        "expected OutcomeUnknown on single send, got {err_a:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 1);

    let repeat_text_a = OutcomeUnknownTaskSend { send: send_a }
        .to_text()
        .expect("encode OutcomeUnknownTaskSend text");
    assert!(repeat_text_a.starts_with("ou_"));
    let parsed_a =
        OutcomeUnknownTaskSend::parse(&repeat_text_a).expect("parse OutcomeUnknownTaskSend text");

    let repaired_a = repeat_task_send(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &parsed_a.send,
    )
    .await
    .expect("repeat_task_send repairs committed send");
    match repaired_a {
        RepeatOutcome::Repaired {
            first_call_committed: true,
            answer,
        } => match answer.item {
            SendItemOutcome::Sent { task_run_id, .. } => assert_eq!(task_run_id, expected_id_a),
            other => panic!("expected Sent outcome on repaired single send, got {other:?}"),
        },
        other => panic!("expected Repaired(first_call_committed=true), got {other:?}"),
    }

    // End the run and repeat AGAIN -> post-end repeat still confirms first_call_committed = true!
    let _ = fx
        .end_task_run_completed(expected_id_a, fx.period_14d_class)
        .await;
    let post_end = repeat_task_send(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &parsed_a.send,
    )
    .await
    .expect("post-end repeat succeeds");
    assert!(matches!(
        post_end,
        RepeatOutcome::Repaired {
            first_call_committed: true,
            ..
        }
    ));

    // Part B: Pre-commit reset (socket severed before COMMIT reaches PG -> PG rolls back) ->
    // repeat_task_send applies cleanly with first_call_committed = false!
    let send_b = prepare_plain_send(
        &fx,
        "plain_task",
        b"pre-commit-reset",
        1,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let expected_id_b = send_b.task_run_id;

    warm_pool_connection(&proxy_pool).await;
    proxy.arm_reset_before_next_commit();
    let err_b = send_task(
        &proxy_pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send_b,
        SendMode::Fresh,
    )
    .await
    .expect_err("pre-commit reset must fail");
    assert!(
        matches!(
            &err_b,
            SendTaskError::OutcomeUnknown { .. } | SendTaskError::Broker(BrokerError::Statement(_))
        ),
        "expected connection/outcome error on pre-commit reset, got {err_b:?}"
    );
    assert_eq!(proxy.intercepted_before_commits(), 1);

    // Confirm PG rolled back the uncommitted row before repeat runs.
    let pre_repeat_exists: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE id = $1")
            .bind(expected_id_b)
            .fetch_one(&fx.pool)
            .await
            .expect("check rolled back row");
    assert_eq!(pre_repeat_exists, 0);

    let repaired_b = repeat_task_send(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send_b,
    )
    .await
    .expect("repeat after pre-commit reset applies cleanly");
    assert!(matches!(
        repaired_b,
        RepeatOutcome::Repaired {
            first_call_committed: false,
            ..
        }
    ));

    // Part C: Lost multi-item batch commit reply -> opaque OutcomeUnknownTaskSendBatch text ->
    // repeat_task_send_batch confirms all 4 items with zero duplicates!
    let now_batch = fx.db_now().await;
    let now_micros = now_batch.timestamp_millis();
    let batch_ids: Vec<Uuid> = (0..4)
        .map(|_| crate::core::history::identity::uuid7::mint_task_id_at(now_micros).unwrap())
        .collect();
    let batch_items: Vec<TaskSendItem> = (0..4)
        .map(|i| TaskSendItem {
            task_run_id: Some(batch_ids[i]),
            task_name: "plain_task".to_owned(),
            queue_override: None,
            plain_input: format!("batch-lost-{i}").into_bytes(),
            priority: 50,
            priority_source: OptionSource::Definition,
            max_attempts: 2,
            retention_class_id: fx.period_14d_class,
            retention_source: OptionSource::Definition,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: if i % 2 == 0 {
                Some(
                    SendOnce::new(format!("batch-key-{i}-{}", mint_task_id().unwrap()), 120)
                        .unwrap(),
                )
            } else {
                None
            },
            declared_run_limit: None,
            trace: None,
            sent_at: Some(now_batch),
        })
        .collect();
    let prepared_batch = prepare_task_send_batch(
        &TaskSendBatch::new(batch_items),
        &PrepareSendConfig::default(),
    )
    .expect("prepare 4-item batch");

    warm_pool_connection(&proxy_pool).await;
    proxy.arm_reset_next_commit_reply();
    let err_batch = send_task_batch(
        &proxy_pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared_batch,
        SendMode::Fresh,
    )
    .await
    .expect_err("post-commit reset on batch send must return OutcomeUnknown");
    assert!(
        matches!(&err_batch, SendTaskError::OutcomeUnknown { .. }),
        "expected OutcomeUnknown on batch send, got {err_batch:?}"
    );
    assert_eq!(proxy.intercepted_commit_replies(), 2);

    let batch_text = OutcomeUnknownTaskSendBatch {
        batch: prepared_batch,
    }
    .to_text()
    .expect("encode OutcomeUnknownTaskSendBatch text");
    assert!(batch_text.starts_with("ou_"));
    let parsed_batch = OutcomeUnknownTaskSendBatch::parse(&batch_text)
        .expect("parse OutcomeUnknownTaskSendBatch text");

    let repaired_batch = repeat_task_send_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &parsed_batch.batch,
    )
    .await
    .expect("repeat_task_send_batch repairs committed batch");
    match repaired_batch {
        RepeatOutcome::Repaired {
            first_call_committed: true,
            answer,
        } => {
            assert_eq!(answer.items.len(), 4);
            for (expected_id, outcome) in batch_ids.iter().zip(&answer.items) {
                match outcome {
                    SendItemOutcome::Sent { task_run_id, .. } => {
                        assert_eq!(task_run_id, expected_id);
                    }
                    other => panic!("expected Sent for {expected_id}, got {other:?}"),
                }
            }
        }
        other => panic!("expected batch Repaired(first_call_committed=true), got {other:?}"),
    }

    let batch_rows: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE id = ANY($1)")
            .bind(&batch_ids[..])
            .fetch_one(&fx.pool)
            .await
            .expect("count batch rows");
    assert_eq!(batch_rows, 4);

    // Part D: 6 concurrent callers sending the SAME `Once` idempotency key race cleanly:
    // exactly 1 Sent, 5 KeyReplayed with identical task_run_id, 1 row in DB!
    let shared_key = format!("concurrent-once-key-{}", mint_task_id().unwrap());
    let race_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 8));
    let barrier = Arc::new(Barrier::new(6));
    let mut handles = Vec::with_capacity(6);
    for _ in 0..6 {
        let prepared = prepare_plain_send(
            &fx,
            "plain_task",
            b"same-key-payload",
            1,
            Some(SendOnce::new(shared_key.clone(), 300).unwrap()),
            TaskSendDue::Immediate,
            None,
        )
        .await;
        let pool = Arc::clone(&race_pool);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _ = b.wait().await;
            send_task(
                &pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
        }));
    }

    let mut sent_ids = Vec::new();
    let mut replayed_ids = Vec::new();
    for h in handles {
        let ans = h
            .await
            .expect("join key race")
            .expect("same-key send succeeds");
        match ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => sent_ids.push(task_run_id),
            SendItemOutcome::Replayed { task_run_id, .. } => replayed_ids.push(task_run_id),
        }
    }
    assert_eq!(sent_ids.len(), 1);
    assert_eq!(replayed_ids.len(), 5);
    assert!(replayed_ids.iter().all(|id| *id == sent_ids[0]));

    let key_run_count: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_runs WHERE id = $1")
            .bind(sent_ids[0])
            .fetch_one(&fx.pool)
            .await
            .expect("count key race task run");
    assert_eq!(key_run_count, 1);

    proxy_pool.close();
    race_pool.close();
}

// ===========================================================================
// The held end of the coordinator through a cut database
// ===========================================================================

/// How long the proxy keeps the database cut off in the held end tests.
const HELD_END_CUT_FOR: Duration = Duration::from_millis(1_200);

/// The longest the end of a held end test may take.
const HELD_END_SETTLE_BOUND: Duration = Duration::from_secs(30);

/// A coordinator of the fixture's worker for `plain_task` on the isolated
/// route of the `default` queue, whose main pool is `main_pool`, holding its
/// ends in `held_ends`.
fn held_end_coordinator(
    fx: &TaskSendFixture,
    main_pool: CorePool,
    held_ends: crate::worker::held_ends::HeldEnds,
) -> crate::worker::worker::WorkerCoordinator {
    let queue_id = fx.ids.queues["default"];
    let route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    crate::worker::worker::WorkerCoordinator::new(
        Arc::new(main_pool),
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1)),
        StatementLog::Off,
        None,
        crate::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::relay::AppOutboxRelays::none(),
        crate::worker::worker::WorkerCoordinatorConfig {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            isolated_routes: std::collections::HashMap::new(),
            registered_bodies: crate::worker::claim_pass::RegisteredTaskBodies::from_ids([(
                fx.ids.task_names["plain_task"],
                ExecutionMode::Isolated,
            )]),
            wake_up_routes: Vec::new(),
            registered_workflow_versions:
                crate::worker::claim_pass::RegisteredWorkflowVersions::default(),
            segment_limits: std::collections::HashMap::new(),
            wake_up_policy: None,
            claim_limit: crate::broker::claims::ClaimLimit::from_constant(4),
            claim_lease: Duration::from_secs(60),
            max_claim_renew_age: Duration::from_secs(180),
            end_batch_flushers: std::num::NonZeroUsize::MIN,
            end_batch_queue_capacity: 64,
            end_batch_options: crate::broker::terminalization::EndBatchOptions::default(),
            held_ends,
            owner_death_span: Duration::from_secs(30),
            reaper_options: crate::worker::recovery::ReaperPassOptions::default(),
            live_wake_ups: crate::worker::cancel_router::LiveWakeUps::default(),
        },
    )
}

/// Send one `plain_task` and claim and begin it through `coordinator`.
async fn begun_through(
    fx: &TaskSendFixture,
    coordinator: &crate::worker::worker::WorkerCoordinator,
) -> crate::worker::claim_pass::PreparedBegunAttempt {
    let prepared = prepare_plain_send(
        fx,
        "plain_task",
        b"{}",
        1,
        None,
        TaskSendDue::Immediate,
        None,
    )
    .await;
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send task");
    let task_run_id = match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let turn = coordinator
        .run_claim_turn(
            &CancellationToken::new(),
            std::num::NonZeroUsize::new(16).expect("16 is not zero"),
            crate::worker::claim_pass::BeginRoom::unbounded(),
        )
        .await
        .expect("the claim turn runs");
    turn.ready_to_dispatch
        .into_iter()
        .map(|dispatchable| dispatchable.attempt)
        .find(|attempt| attempt.task_run_id == task_run_id)
        .expect("the sent task is claimed and begun")
}

/// The end rows of a task run.
async fn end_rows_of(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies.horsies_task_run_ends WHERE task_run_id = $1")
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("count the end rows")
}

/// The end that the worker owes `attempt`, whose input is not text.
fn input_not_text(
    attempt: &crate::worker::claim_pass::PreparedBegunAttempt,
) -> crate::worker::worker::EndBeforeLaunch {
    crate::worker::worker::EndBeforeLaunch {
        attempt: attempt.clone(),
        cause: crate::worker::worker::NoLaunchCause::InputNotText,
    }
}

/// The coordinator's end path (the end of an attempt whose input is not
/// text) holds an end whose database the proxy cuts off and sends it again by
/// the same rule as the slots' writer: when the database answers again the
/// end is written once, and the worker is not asked to stop.
#[tokio::test]
async fn fault_a_coordinator_end_is_sent_again_through_a_cut_database_and_written_once() {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let liveness = crate::worker::liveness::LivenessState::new(CancellationToken::new());
    let held_ends = crate::worker::held_ends::test_held_ends_on(
        liveness.gate(),
        crate::worker::reconnect_flush::LockRegains::new(),
        HELD_END_SETTLE_BOUND,
    );
    let coordinator = held_end_coordinator(
        &fx,
        proxy.open_warm_pool(fx.pool.url()).await,
        held_ends.clone(),
    );
    let attempt = begun_through(&fx, &coordinator).await;
    let owed = input_not_text(&attempt);
    proxy.cut_connections();
    let started = Instant::now();

    let (settled, ()) = tokio::join!(
        tokio::time::timeout(
            HELD_END_SETTLE_BOUND,
            coordinator.settle_before_launch(&owed),
        ),
        async {
            tokio::time::sleep(HELD_END_CUT_FOR).await;
            proxy.restore_connections();
        },
    );

    let outcome = settled
        .expect("the settle ends within its bound")
        .expect("the end is written once the database answers");
    assert!(outcome.is_applied_or_already(), "{outcome:?}");
    assert!(started.elapsed() >= HELD_END_CUT_FOR);
    // The warm connection breaks at the first send; a later send meets a
    // refused connect.
    assert!(
        proxy.refused_connections() >= 1,
        "{}",
        proxy.refused_connections()
    );
    assert_eq!(end_rows_of(&fx, attempt.task_run_id).await, 1);
    assert_eq!(
        liveness.end_path_stop(),
        crate::worker::liveness::EndPathStopSeen::NotRequested
    );
    assert_eq!(held_ends.ends_in_flight(), 0);
    let _closed = coordinator.shutdown().await;
}

/// A coordinator end whose database stays cut off is held until `T_self`
/// (2 s here): the settle answers the held end past the self-stop with its
/// task run, the worker is asked to stop by the liveness rule, its claim
/// gate is closed, and nothing was written.
#[tokio::test]
async fn fault_a_coordinator_end_held_for_t_self_stops_the_worker_by_the_liveness_rule() {
    const SELF_STOP_AFTER: Duration = Duration::from_secs(2);
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let liveness = crate::worker::liveness::LivenessState::new(CancellationToken::new());
    let held_ends = crate::worker::held_ends::test_held_ends_on(
        liveness.gate(),
        crate::worker::reconnect_flush::LockRegains::new(),
        SELF_STOP_AFTER,
    );
    let coordinator = held_end_coordinator(
        &fx,
        proxy.open_warm_pool(fx.pool.url()).await,
        held_ends.clone(),
    );
    let attempt = begun_through(&fx, &coordinator).await;
    assert_eq!(
        coordinator.claim_gate(),
        crate::worker::held_ends::ClaimGate::Open
    );
    proxy.cut_connections();

    let owed = input_not_text(&attempt);
    let settled = tokio::time::timeout(
        HELD_END_SETTLE_BOUND,
        coordinator.settle_before_launch(&owed),
    )
    .await
    .expect("the settle ends within its bound");

    match settled {
        Err(crate::worker::worker::WorkerCoordinatorError::EndHeldPastSelfStop {
            task_run_id,
            stop,
            ..
        }) => {
            assert_eq!(task_run_id, attempt.task_run_id);
            assert_eq!(
                liveness.end_path_stop(),
                crate::worker::liveness::EndPathStopSeen::Requested(stop)
            );
        }
        other => panic!("expected the held end past the self-stop, got {other:?}"),
    }
    assert_eq!(
        coordinator.claim_gate(),
        crate::worker::held_ends::ClaimGate::LivenessClosed
    );
    assert_eq!(held_ends.ends_in_flight(), 0);
    proxy.restore_connections();
    assert_eq!(end_rows_of(&fx, attempt.task_run_id).await, 0);
    let _closed = coordinator.shutdown().await;
}

// ===========================================================================
// An attempt past its own timeout at a draining kill of its shared child
// ===========================================================================

/// The occupant facts of the begun attempt `fence` of `shared_task`.
fn shared_occupant(
    fence: &AttemptFence,
    task_name_id: i32,
    is_stuck: bool,
    own_timeout_passed: bool,
) -> ChildOccupantFacts {
    ChildOccupantFacts {
        task_run_id: fence.task_run_id,
        task_name_id,
        task_name: "shared_task".to_owned(),
        attempt: fence.attempt,
        max_attempts: 1,
        current_suspect_count: 0,
        is_stuck,
        is_stop_requested: false,
        own_timeout_passed,
    }
}

/// The seat end, the exit facts and the error code of the end of `task_run_id`.
async fn end_facts(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
) -> (i16, Option<i16>, Option<i32>, String) {
    sql::query_as(
        "SELECT e.ended_how, e.exit_kind, e.exit_value, c.code \
         FROM horsies.horsies_task_run_ends e \
         JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read the end")
}

/// An attempt whose own timeout had passed, and which was not stuck, when a
/// draining kill ended its shared child (a stuck neighbour drained it): the
/// classification of the exit gives it seat end 9 (`TASK_TIMEOUT`) with the
/// exit facts of the kill, and the end batch writes its end with them, as it
/// writes the end of the stuck neighbour (seat end 14, `TASK_STUCK`). With
/// Rust bodies a live run never reaches this state: a thread run is out of
/// time once its deadline is reported, and an async Rust body is dropped at
/// its cancel; a host-held body of a client in its cancel grace reaches it.
#[tokio::test]
async fn fault_an_attempt_past_its_timeout_at_a_draining_kill_ends_with_seat_end_9_and_the_exit_of_the_kill(
) {
    let fx = TaskSendFixture::new().await;
    seed_all_builtin_error_codes(&fx).await;
    let task_name_id = fx.ids.task_names["shared_task"];
    let mut fences = Vec::with_capacity(2);
    for input in [b"past-its-timeout".as_slice(), b"stuck".as_slice()] {
        let (fence, _) = send_and_claim_begin(
            &fx,
            "shared_task",
            "default",
            ExecutionMode::SharedAsync,
            input,
            1,
        )
        .await;
        fences.push(fence);
    }
    let occupants = [
        shared_occupant(&fences[0], task_name_id, false, true),
        shared_occupant(&fences[1], task_name_id, true, true),
    ];
    let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(libc::SIGKILL)).unwrap();
    let classified = classify_child_exit(
        ExecutionMode::SharedAsync,
        1,
        ChildExitTrigger::DrainingKill {
            exit_facts: sigkill,
        },
        &occupants,
    );
    let seat_ends: Vec<SeatEndCode> = classified.verdicts.iter().map(|v| v.seat_end).collect();
    assert_eq!(
        seat_ends,
        [
            SeatEndCode::TimeLimitAloneInOwnCode,
            SeatEndCode::StuckChildKilled
        ]
    );
    let items: Vec<EndTaskRunItem> = fences
        .iter()
        .zip(&classified.verdicts)
        .map(|(fence, verdict)| {
            EndTaskRunItem::worker_failed(
                *fence,
                fx.period_14d_class,
                verdict.seat_end,
                Some(verdict.exit_facts),
                verdict.built_in_code.as_str(),
                Some("killed at the drain of its child".to_owned()),
                None,
                None,
            )
        })
        .collect();
    let ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &items,
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the end batch writes both ends");
    assert_eq!(ended.results.len(), 2);
    let signal = Some(libc::SIGKILL);
    assert_eq!(
        end_facts(&fx, fences[0].task_run_id).await,
        (9, Some(1), signal, "TASK_TIMEOUT".to_owned())
    );
    assert_eq!(
        end_facts(&fx, fences[1].task_run_id).await,
        (14, Some(1), signal, "TASK_STUCK".to_owned())
    );
}
