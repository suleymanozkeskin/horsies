//! Host-held work that a TypeScript async task body leaves on its event loop.
//!
//! The core child host ends an async attempt only after the work of its run
//! has ended: it waits, then asks the work to stop in cancel rounds, and
//! reports what stays alive. Work on the JavaScript event loop is known to
//! the core only when the host registers it as host-held work of the run
//! (`RunHandle::register_host_work`). This module keeps that registration for
//! TypeScript.
//!
//! - The JavaScript side (`horsies/src/engine/left_work.ts`) tracks the timers
//!   that a body creates in its `AsyncLocalStorage` context. It calls
//!   [`host_work_register`] when a timer is created and [`host_work_end`]
//!   when the timer fires, is cleared, or is stopped.
//! - Each accepted timer is one `HostWork` of the run. A watcher task of the
//!   run waits for the cancel rounds of the core and calls the JavaScript stop
//!   callback (`setHostWorkStop`) once per round with the run token and the
//!   piece id. The JavaScript side clears the timer and ends the piece.
//! - The session stays in the process table while the body runs, and after
//!   it returns while a piece is alive. It leaves the table when the body has
//!   returned and no piece is alive. A registration that arrives after the
//!   run closed is refused, and the timer is cleared at once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use horsies_core::host::{current_run, HostWork, RunHandle};
use napi::bindgen_prelude::{BigInt, FnArgs, Function};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::Status;
use napi_derive::napi;
use tokio::sync::oneshot;

use crate::call::guard::sync_call;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::values::boundary::{bigint_of_u64, u64_of_bigint};

/// The queue bound of JavaScript stop calls. Engine tuning: a full queue
/// drops that round's stop call, and the next cancel round asks again, so
/// correctness does not depend on this bound.
const STOP_QUEUE_BOUND: usize = 1024;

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

    /// Register one piece named `name`. `None` when the core refuses it, or
    /// when the body answered and no piece is alive.
    fn register(self: &Arc<Self>, name: &str) -> Option<u64> {
        let sessions = lock_sessions();
        if !sessions.contains_key(&self.token) {
            return None;
        }
        let mut state = self.lock_state();
        if state.body_finished && state.pieces.is_empty() {
            return None;
        }
        let work = self.handle.register_host_work(name).ok()?;
        let piece_id = state.next_piece;
        state.next_piece = state.next_piece.wrapping_add(1);
        let (ended_tx, ended_rx) = oneshot::channel();
        state.pieces.insert(piece_id, Piece { ended: ended_tx });
        drop(state);
        drop(sessions);
        let token = self.token;
        let _detached = self
            .runtime
            .spawn(watch_piece(work, ended_rx, token, piece_id));
        Some(piece_id)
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

/// The host-held work session of the async body that runs now. `None`
/// outside an async task run (the test runtime, a blocking body).
pub(crate) struct RunWorkBody {
    session: Option<Arc<RunWorkSession>>,
}

impl RunWorkBody {
    pub(crate) fn of_current_run() -> Option<RunWorkBody> {
        let handle = current_run().ok()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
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
        Some(RunWorkBody {
            session: Some(session),
        })
    }

    /// The token that JavaScript uses for the timers of this run.
    pub(crate) fn token(&self) -> Option<BigInt> {
        self.session
            .as_ref()
            .map(|session| bigint_of_u64(session.token))
    }

    /// Mark the body as answered. Further work is refused when no piece is
    /// alive; the session stays while a piece is alive.
    pub(crate) fn finish(&mut self) {
        if let Some(session) = self.session.take() {
            session.finish_body();
        }
    }
}

impl Drop for RunWorkBody {
    fn drop(&mut self) {
        self.finish();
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
        match u32::try_from(horsies_core::host::MAX_RUN_WORK) {
            Ok(bound) => Envelope::Value(bound),
            Err(cause) => Envelope::Thrown(NativeThrown::ClientDefect {
                subject: "host_work_bound".to_owned(),
                rule: format!("the core bound MAX_RUN_WORK does not fit u32: {cause}"),
            }),
        }
    })
}

/// Register one piece of host-held work of the run `run_token`, named
/// `name`. Gives the piece id, or `null` when the core refused the piece.
#[napi(ts_return_type = "NativeEnvelope<bigint | null>")]
pub fn host_work_register(run_token: BigInt, name: String) -> Envelope<Option<BigInt>> {
    sync_call("host_work_register", || {
        let token = match u64_of_bigint("runToken", &run_token) {
            Ok(token) => token,
            Err(refusal) => return Envelope::Thrown(refusal.into()),
        };
        let Some(session) = session_of(token) else {
            return Envelope::Value(None);
        };
        match session.register(&name) {
            Some(piece_id) => Envelope::Value(Some(bigint_of_u64(piece_id))),
            None => Envelope::Value(None),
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
        let envelope: Envelope<Option<BigInt>> = Envelope::Thrown(refused.into());
        assert!(matches!(
            envelope,
            Envelope::Thrown(NativeThrown::ClientDefect { .. })
        ));
    }
}
