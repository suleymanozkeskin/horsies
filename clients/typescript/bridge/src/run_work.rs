//! The work of a TypeScript body on its event loop: the body itself, and the
//! timers that it leaves.
//!
//! The core child host gives a seat back only after the work on it has ended:
//! it waits, then asks the work to stop in cancel rounds, and reports what
//! stays alive. Work on the JavaScript event loop is known to the core only
//! when the host registers it as host-held work
//! (`RunHandle::register_host_work`). The body of a task and of an inline step
//! is work of its run. A durable body, the body of a database step and a graph
//! builder are work of their wake-up. This module keeps that registration for
//! TypeScript, and "run" means the run or the wake-up here.
//!
//! - [`body_answer`] calls each of these bodies. The body is one piece of its
//!   run from before its start to its settle call ([`BodyWork`]). The core
//!   drops the Rust future of a body that it stops, and JavaScript cannot stop
//!   a running function, so that future is not the body: a body that runs on
//!   stays work of its run until it settles, or until the worker kills the
//!   child process ([`BodyCall`]).
//! - The JavaScript side (`perennial/src/engine/left_work.ts`) tracks the timers
//!   that a body creates in its `AsyncLocalStorage` context. It calls
//!   [`host_work_register`] when the run must wait for a timer and
//!   [`host_work_end`] when the timer fires, is cleared, is detached
//!   (`unref()`), or is stopped.
//! - Each accepted timer is one `HostWork` of the run. A watcher task of the
//!   run waits for the cancel rounds of the core and calls the JavaScript stop
//!   callback (`setHostWorkStop`) once per round with the run token and the
//!   piece id. The JavaScript side clears the timer and ends the piece.
//! - The session stays in the process table while the body runs, and after
//!   it settles while a piece is alive. It leaves the table when the body has
//!   settled and no piece is alive: a registration then answers
//!   [`HostWorkRegistration::RunOver`]. A run that is being stopped refuses
//!   a registration ([`HostWorkRegistration::RunEnding`]).

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use napi::bindgen_prelude::{BigInt, FnArgs, FromNapiValue, Function, ToNapiValue};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::Status;
use napi_derive::napi;
use perennial_core::host::{
    current_run, run_cancel_signal, ClientEnd, HostWait, HostWork, HostWorkRefused, RunHandle,
    MAX_RUN_WORK,
};
use tokio::sync::oneshot;

use crate::call::callback::{AnswerWait, CallbackFailure, JsCallback, LeftCall, NotRunCause};
use crate::call::guard::sync_call;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::values::boundary::{bigint_of_u64, u64_of_bigint};

/// The queue bound of JavaScript stop calls: every piece that one run may
/// hold has a place. A run asks its work to stop in few rounds, so a piece
/// whose call finds no place in any of them would never be stopped. When more
/// runs stop at once and the queue is full, the next round asks again.
const STOP_QUEUE_BOUND: usize = MAX_RUN_WORK;

/// The threadsafe function that asks JavaScript to stop one timer piece.
type JsHostWorkStop = ThreadsafeFunction<
    FnArgs<(BigInt, BigInt)>,
    (),
    FnArgs<(BigInt, BigInt)>,
    Status,
    false,
    true,
    STOP_QUEUE_BOUND,
>;

static STOP_HANDLER: Mutex<Option<Arc<JsHostWorkStop>>> = Mutex::new(None);
static SESSIONS: LazyLock<Mutex<HashMap<u64, Arc<RunWorkSession>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static NEXT_RUN_TOKEN: AtomicU64 = AtomicU64::new(1);

fn lock_sessions() -> MutexGuard<'static, HashMap<u64, Arc<RunWorkSession>>> {
    SESSIONS.lock().unwrap_or_else(PoisonError::into_inner)
}

fn session_of(token: u64) -> Option<Arc<RunWorkSession>> {
    lock_sessions().get(&token).cloned()
}

/// One registered piece of host-held work of a run.
struct Piece {
    ended: oneshot::Sender<()>,
}

struct SessionState {
    body_finished: bool,
    next_piece: u64,
    pieces: HashMap<u64, Piece>,
}

/// The host-held work of one run: its handle in the core, the runtime that
/// watches its cancel rounds, and the pieces alive now.
struct RunWorkSession {
    token: u64,
    handle: RunHandle,
    runtime: tokio::runtime::Handle,
    state: Mutex<SessionState>,
}

impl RunWorkSession {
    fn lock_state(&self) -> MutexGuard<'_, SessionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Mark the body as answered, and remove the session when no piece is alive.
    fn finish_body(&self) {
        {
            let mut state = self.lock_state();
            state.body_finished = true;
        }
        self.remove_when_done();
    }

    /// Remove the session from the process table when the body answered and
    /// no piece is alive.
    fn remove_when_done(&self) {
        let mut sessions = lock_sessions();
        let state = self.lock_state();
        if state.body_finished && state.pieces.is_empty() {
            let _removed = sessions.remove(&self.token);
        }
    }

    /// Register one piece named `name`, when the run still takes work.
    fn register(self: &Arc<Self>, name: &str) -> HostWorkRegistration {
        let sessions = lock_sessions();
        let mut state = self.lock_state();
        let over = state.body_finished && state.pieces.is_empty();
        if over || !sessions.contains_key(&self.token) {
            return HostWorkRegistration::RunOver;
        }
        let work = match self.handle.register_host_work(name) {
            Ok(work) => work,
            Err(HostWorkRefused::RunEnded) => return HostWorkRegistration::RunEnding,
            Err(HostWorkRefused::TooMuchWork { bound: _ }) => {
                return HostWorkRegistration::TooMuchWork
            }
        };
        let piece_id = state.next_piece;
        state.next_piece = state.next_piece.wrapping_add(1);
        let (ended_tx, ended_rx) = oneshot::channel();
        state.pieces.insert(piece_id, Piece { ended: ended_tx });
        drop(state);
        drop(sessions);
        let _detached = self
            .runtime
            .spawn(watch_piece(work, ended_rx, self.token, piece_id));
        HostWorkRegistration::Registered {
            piece_id: bigint_of_u64(piece_id),
        }
    }

    /// End the piece `piece_id`: its watcher ends the core `HostWork`.
    fn end_piece(&self, piece_id: u64) {
        let sender = {
            let mut state = self.lock_state();
            state.pieces.remove(&piece_id).map(|piece| piece.ended)
        };
        if let Some(sender) = sender {
            let _sent = sender.send(());
        }
        self.remove_when_done();
    }
}

/// Watch the cancel rounds of one piece and ask JavaScript to stop it. The
/// watcher owns the `HostWork` and ends it when the piece ends.
async fn watch_piece(work: HostWork, mut ended: oneshot::Receiver<()>, token: u64, piece_id: u64) {
    let mut rounds_seen = 0_u32;
    loop {
        tokio::select! {
            _ended = &mut ended => break,
            rounds = work.stop_round_after(rounds_seen) => {
                rounds_seen = rounds;
                notify_stop(token, piece_id);
            }
        }
    }
    work.end();
}

/// Ask JavaScript to stop one piece. A call that does not reach JavaScript
/// leaves the piece alive for the next cancel round.
fn notify_stop(token: u64, piece_id: u64) {
    let handler = STOP_HANDLER
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let Some(handler) = handler else {
        return;
    };
    let _status = handler.call(
        FnArgs::from((bigint_of_u64(token), bigint_of_u64(piece_id))),
        ThreadsafeFunctionCallMode::NonBlocking,
    );
}

/// The body that runs now, as work of its run: its piece of host-held work,
/// and the session of its timers. The drop ends both, in the order "the
/// session, then the piece": the body settled, or its function never starts.
struct BodyWork {
    session: Arc<RunWorkSession>,
    /// Held for its drop, which ends the piece.
    _piece: HostWork,
}

impl BodyWork {
    /// Enter the body of the current run into its work, named `name` in
    /// reports, before JavaScript starts it. `None` outside a run and a
    /// wake-up, as for the stand-in of a queued task of the test runtime.
    ///
    /// Errors: the refusal of the core; the body must not start then.
    fn of_current_run(name: &str) -> Result<Option<Self>, HostWorkRefused> {
        let (Ok(handle), Ok(runtime)) = (current_run(), tokio::runtime::Handle::try_current())
        else {
            return Ok(None);
        };
        let piece = handle.register_host_work(name)?;
        let token = NEXT_RUN_TOKEN.fetch_add(1, Ordering::Relaxed);
        let session = Arc::new(RunWorkSession {
            token,
            handle,
            runtime,
            state: Mutex::new(SessionState {
                body_finished: false,
                next_piece: 1,
                pieces: HashMap::new(),
            }),
        });
        let previous = lock_sessions().insert(token, Arc::clone(&session));
        debug_assert!(previous.is_none(), "a run token is unique");
        Ok(Some(Self {
            session,
            _piece: piece,
        }))
    }

    /// The token that JavaScript uses for the timers of this run.
    fn token(&self) -> BigInt {
        bigint_of_u64(self.session.token)
    }

    /// The core dropped the future of this body, and the body runs on with the
    /// open call `call`: it stays work of its run until it settles. Nothing
    /// bounds this wait here: the core reports a body that does not end, and
    /// the worker kills the child process.
    fn hold_until_settled<Answer: Send + 'static>(self, call: AnswerWait<Answer>) {
        let runtime = self.session.runtime.clone();
        let _detached = runtime.spawn(async move {
            let _answer_with_no_reader = call.await;
            drop(self);
        });
    }
}

impl Drop for BodyWork {
    fn drop(&mut self) {
        self.session.finish_body();
    }
}

/// Why the call of a JavaScript body gave no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NoBodyAnswer {
    /// The run took no work: its body did not start.
    NotStarted(HostWorkRefused),
    /// The call into JavaScript failed.
    CallFailed(CallbackFailure),
}

impl NoBodyAnswer {
    /// The end that the client gives to the run of a body that gave no answer.
    /// Pure.
    pub(crate) fn client_end(&self) -> ClientEnd {
        match self {
            Self::NotStarted(_) => ClientEnd::BeforeBodyStart,
            Self::CallFailed(failure) => client_end_of_callback(failure),
        }
    }
}

/// The end that the client gives to the run of a body whose call into
/// JavaScript gave no answer for `failure`: a call that never reached
/// JavaScript ran no body; an environment that ended while a call waited may
/// have ended a body that ran; every other cause is a defect of the package or
/// of the bridge. Pure.
pub(crate) fn client_end_of_callback(failure: &CallbackFailure) -> ClientEnd {
    match failure {
        CallbackFailure::NotRun {
            cause: NotRunCause::QueueFull,
        } => ClientEnd::BeforeBodyStart,
        CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        } => ClientEnd::ChildProcessEnded,
        CallbackFailure::NoAnswer { .. }
        | CallbackFailure::Threw { .. }
        | CallbackFailure::Panicked { .. }
        | CallbackFailure::AnswerRefused { .. }
        | CallbackFailure::NodeApiRefused { .. }
        | CallbackFailure::OnJavaScriptThread => ClientEnd::ClientDefect,
    }
}

impl fmt::Display for NoBodyAnswer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotStarted(refused) => write!(formatter, "the body did not start: {refused}"),
            Self::CallFailed(failure) => {
                write!(formatter, "the call of the body failed: {failure:?}")
            }
        }
    }
}

/// Call the JavaScript body `name` with what `invocation` makes of the token of
/// its work, and wait for its answer. The body is work of the run or the
/// wake-up whose code this future is.
///
/// The answer comes when the promise of the body settled. A drop of this future
/// does not end a body that runs ([`BodyCall`]).
///
/// Errors: [`NoBodyAnswer`].
pub(crate) async fn body_answer<Invocation, Answer>(
    dispatcher: &JsCallback<Invocation, Answer>,
    name: &str,
    invocation: impl FnOnce(Option<BigInt>) -> Invocation,
) -> Result<Answer, NoBodyAnswer>
where
    Invocation: ToNapiValue + 'static,
    Answer: FromNapiValue + Send + 'static,
{
    // Outside a run (a stand-in of a test) no time limit runs.
    let host_wait = run_cancel_signal()
        .ok()
        .map(|signal| signal.waits_for_its_host());
    answer_of_the_body(dispatcher, name, host_wait, invocation).await
}

/// [`body_answer`] for the body of a database step, whose timeout is not the one of
/// the run around it: `host_wait` is the wait of the step for the JavaScript thread.
pub(crate) async fn step_body_answer<Invocation, Answer>(
    dispatcher: &JsCallback<Invocation, Answer>,
    name: &str,
    host_wait: HostWait,
    invocation: impl FnOnce(Option<BigInt>) -> Invocation,
) -> Result<Answer, NoBodyAnswer>
where
    Invocation: ToNapiValue + 'static,
    Answer: FromNapiValue + Send + 'static,
{
    answer_of_the_body(dispatcher, name, Some(host_wait), invocation).await
}

async fn answer_of_the_body<Invocation, Answer>(
    dispatcher: &JsCallback<Invocation, Answer>,
    name: &str,
    host_wait: Option<HostWait>,
    invocation: impl FnOnce(Option<BigInt>) -> Invocation,
) -> Result<Answer, NoBodyAnswer>
where
    Invocation: ToNapiValue + 'static,
    Answer: FromNapiValue + Send + 'static,
{
    let work = BodyWork::of_current_run(name).map_err(NoBodyAnswer::NotStarted)?;
    let token = work.as_ref().map(BodyWork::token);
    let call = dispatcher
        .start_call_of(invocation(token), host_wait)
        .map_err(NoBodyAnswer::CallFailed)?;
    BodyCall {
        open: Some((call, work)),
    }
    .await
    .map_err(NoBodyAnswer::CallFailed)
}

/// The wait for the answer of one body, with the work of its run (`None`
/// outside a run).
///
/// The work of the body ends before its answer is given: the core then sees
/// only what the body left. The core drops this wait when it stops the body
/// and the body does not settle in its grace. A body that JavaScript has not
/// started (another body held the thread) then never starts; one that runs is
/// held ([`BodyWork::hold_until_settled`]).
struct BodyCall<Answer: Send + 'static> {
    /// `None` after the answer.
    open: Option<(AnswerWait<Answer>, Option<BodyWork>)>,
}

impl<Answer: Send + 'static> Future for BodyCall<Answer> {
    type Output = Result<Answer, CallbackFailure>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some((call, _work)) = this.open.as_mut() else {
            panic!("client defect: a body call was polled after its answer");
        };
        let answer = std::task::ready!(Pin::new(call).poll(context));
        this.open = None;
        Poll::Ready(answer)
    }
}

impl<Answer: Send + 'static> Drop for BodyCall<Answer> {
    fn drop(&mut self) {
        let Some((call, work)) = self.open.take() else {
            return;
        };
        match (call.end_unless_taken(), work) {
            (LeftCall::Runs(call), Some(work)) => work.hold_until_settled(call),
            (LeftCall::Runs(_) | LeftCall::Ended, _) => {}
        }
    }
}

/// Store the JavaScript callback that stops one timer piece, called from the
/// cancel rounds of the core.
#[napi(
    ts_args_type = "stop: (runToken: bigint, pieceId: bigint) => void",
    ts_return_type = "NativeEnvelope<undefined>"
)]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn set_host_work_stop(stop: Function<FnArgs<(BigInt, BigInt)>, ()>) -> Envelope<()> {
    sync_call("set_host_work_stop", || {
        let built: napi::Result<JsHostWorkStop> = stop
            .build_threadsafe_function::<FnArgs<(BigInt, BigInt)>>()
            .callee_handled::<false>()
            .weak::<true>()
            .max_queue_size::<STOP_QUEUE_BOUND>()
            .build();
        match built {
            Ok(handler) => {
                *STOP_HANDLER.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(Arc::new(handler));
                Envelope::Value(())
            }
            Err(error) => Envelope::Thrown(NativeThrown::ClientDefect {
                subject: "set_host_work_stop".to_owned(),
                rule: format!(
                    "Node-API refused the threadsafe function of the host-work stop: {error}"
                ),
            }),
        }
    })
}

/// The most pieces of host-held work that one run holds alive at once:
/// the bound of `RunHandle::register_host_work`.
#[napi(ts_return_type = "NativeEnvelope<number>")]
pub fn host_work_bound() -> Envelope<u32> {
    sync_call("host_work_bound", || {
        match u32::try_from(perennial_core::host::MAX_RUN_WORK) {
            Ok(bound) => Envelope::Value(bound),
            Err(cause) => Envelope::Thrown(NativeThrown::ClientDefect {
                subject: "host_work_bound".to_owned(),
                rule: format!("the core bound MAX_RUN_WORK does not fit u32: {cause}"),
            }),
        }
    })
}

/// What a run answered to the registration of one piece of host-held work.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostWorkRegistration {
    /// The run waits for the piece until `hostWorkEnd`.
    Registered { piece_id: BigInt },
    /// The run is being stopped: it takes no new piece.
    RunEnding,
    /// The run holds the most pieces that one run may hold.
    TooMuchWork,
    /// The body settled and every piece ended before: the run waits for
    /// nothing any more.
    RunOver,
}

/// Register one piece of host-held work of the run `run_token`, named
/// `name`.
#[napi(ts_return_type = "NativeEnvelope<HostWorkRegistration>")]
pub fn host_work_register(run_token: BigInt, name: String) -> Envelope<HostWorkRegistration> {
    sync_call("host_work_register", || {
        match u64_of_bigint("runToken", &run_token) {
            Ok(token) => Envelope::Value(match session_of(token) {
                Some(session) => session.register(&name),
                None => HostWorkRegistration::RunOver,
            }),
            Err(refusal) => Envelope::Thrown(refusal.into()),
        }
    })
}

/// End the piece `piece_id` of the run `run_token`. The watcher ends its
/// core `HostWork`. A piece already ended or unknown is ignored.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn host_work_end(run_token: BigInt, piece_id: BigInt) -> Envelope<()> {
    sync_call("host_work_end", || {
        let token = match u64_of_bigint("runToken", &run_token) {
            Ok(token) => token,
            Err(refusal) => return Envelope::Thrown(refusal.into()),
        };
        let piece = match u64_of_bigint("pieceId", &piece_id) {
            Ok(piece) => piece,
            Err(refusal) => return Envelope::Thrown(refusal.into()),
        };
        if let Some(session) = session_of(token) {
            session.end_piece(piece);
        }
        Envelope::Value(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_bigint_is_a_client_defect_envelope() {
        let refused = u64_of_bigint("runToken", &BigInt::from(-1_i64))
            .expect_err("a negative run token is outside u64");
        let envelope: Envelope<HostWorkRegistration> = Envelope::Thrown(refused.into());
        assert!(matches!(
            envelope,
            Envelope::Thrown(NativeThrown::ClientDefect { .. })
        ));
    }
}
