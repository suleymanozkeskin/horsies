//! Calls from the core into JavaScript: the callback primitive.
//!
//! - One threadsafe function per registration, built on the JavaScript
//!   thread from the package's wrapper of a JavaScript function
//!   ([`JsCallback::register`]). It is weak: a registration that lives as
//!   long as a handle does not keep the event loop alive; an operation keeps
//!   the loop alive through its own Promise.
//! - A call uses the mode `NonBlocking`. The queue of a registration takes as
//!   many calls as the table of pending calls ([`MAX_PENDING_CALLBACKS`]): a
//!   busy JavaScript thread delays a call and does not refuse it. The seats of
//!   a child (at most 1,000) keep the calls far below the bound, so the end
//!   `NotRun` of a body means that its environment ended or that the bound of
//!   the process is reached. Any other status of Node-API is the defect
//!   `NodeApiRefused` (`call::node_api`).
//! - A call on the JavaScript thread of its registration is refused
//!   (`OnJavaScriptThread`): that thread must run the function, so a
//!   blocking wait there could never end.
//! - At the end of an environment, its cleanup hook ends every pending call
//!   that waits for its JavaScript thread ([`end_pending_calls`]): each one
//!   answers `NotRun { envClosing }`. The calls of another JavaScript thread
//!   of the process go on.
//! - The settle form: the call passes a call id and the argument. The
//!   package's wrapper runs the user function, sync or async, and calls
//!   `settleCallbackReturned(callId, value)` or
//!   `settleCallbackThrew(callId, name, message)`. A table of pending call
//!   ids, bounded by [`MAX_PENDING_CALLBACKS`], holds the senders; the end of
//!   a call (an answer, a drop of its future) removes its entry.
//! - The wait of [`JsCallback::call`] is stated by its caller in a
//!   [`CallbackWait`]: `Within(bound)` ends with `NoAnswer { bound }` at the
//!   bound and removes the pending entry, so a late settle call finds
//!   `unknownCall`; `NoBound` ends at the answer or at the end of the
//!   environment.
//! - The wrapper never throws into Node-API: with `CalleeHandled = false` a
//!   throw there ends the process. A thrown value stays in the package's
//!   table under its call id; Rust gets `Threw { call_id, name, message }`.
//! - The answer is read with its `FromNapiValue` on the JavaScript thread,
//!   in the settle call. An answer that does not read is `AnswerRefused`, a
//!   defect of the package. JavaScript goes on after the settle call, so an
//!   answer keeps no pointer into its memory (`values::answer_bytes`).
//! - The package's wrapper calls `takeCallback(callId)` when the JavaScript
//!   thread takes a call, before it runs the function. A call that ended
//!   before (its caller left while the thread was busy) finds `unknownCall`
//!   there, and its function never starts.
//! - [`JsCallback::start_call`] gives the wait for the answer ([`AnswerWait`])
//!   to a caller that may leave the call and must then know whether the
//!   function runs ([`AnswerWait::end_unless_taken`]).

use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::thread::ThreadId;
use std::time::Duration;

use napi::bindgen_prelude::{sys, BigInt, FnArgs, FromNapiValue, Function, ToNapiValue};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::{JsValue, Status, Unknown};
use napi_derive::napi;
use perennial_core::frame_protocol::note_a_body_began;
use perennial_core::host::HostWait;
use tokio::sync::oneshot;

use crate::call::guard::sync_call;
use crate::call::node_api::{call_status, CallStatus};
use crate::call::thrown::Envelope;
use crate::process_core::environment::environment_ended;
use crate::process_core::panic_rule::take_panic_cause;
use crate::values::boundary::{bigint_of_u64, u64_of_bigint};

/// Most calls into JavaScript that wait for their settle call, over every
/// registration of the process.
pub const MAX_PENDING_CALLBACKS: usize = 65_536;

/// Why a call into JavaScript was not run. Both clear: the caller may run
/// its step again.
#[napi(string_enum = "camelCase")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotRunCause {
    /// The queue of the registration, or the table of pending calls, is
    /// full.
    QueueFull,
    /// The JavaScript environment is closing.
    EnvClosing,
}

/// How long [`JsCallback::call`] waits for the settle call. The caller states
/// it: the type has no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackWait {
    /// The call ends with [`CallbackFailure::NoAnswer`] at `Duration`.
    Within(Duration),
    /// The call ends at the answer or at the end of the environment.
    NoBound,
}

/// Why a call into JavaScript gave no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallbackFailure {
    /// The call did not reach JavaScript, or its answer cannot come. It
    /// clears.
    NotRun { cause: NotRunCause },
    /// No settle call came within `bound` ([`CallbackWait::Within`]). The
    /// call is removed: a late settle call finds no pending call. The
    /// function may still run, or may have run.
    NoAnswer { bound: Duration },
    /// The JavaScript function threw. The thrown value stays in the
    /// package's table under `call_id`.
    Threw {
        call_id: u64,
        name: String,
        message: String,
    },
    /// The Rust read of the answer panicked.
    Panicked { cause: String },
    /// The answer does not read as the answer type: a defect of the package.
    AnswerRefused { cause: String },
    /// Node-API refused the call with `status`: a defect, not a transient
    /// state.
    NodeApiRefused { status: Status },
    /// The call ran on the JavaScript thread of its registration, which
    /// must run the function: a defect of the caller.
    OnJavaScriptThread,
}

/// The threadsafe function of one registration: weak, never throws into
/// Node-API, at most `QUEUE` calls waiting for the JavaScript thread.
pub type CallbackFunction<Argument, const QUEUE: usize> = ThreadsafeFunction<
    FnArgs<(BigInt, Argument)>,
    (),
    FnArgs<(BigInt, Argument)>,
    Status,
    false,
    true,
    QUEUE,
>;

/// One registration of a JavaScript function that the core calls with an
/// `Argument` and that answers an `Answer`. `QUEUE` is the most calls that
/// wait for the JavaScript thread: the bound of the table of pending calls,
/// unless a test names a smaller one.
pub struct JsCallback<
    Argument: ToNapiValue + 'static,
    Answer,
    const QUEUE: usize = MAX_PENDING_CALLBACKS,
> {
    function: CallbackFunction<Argument, QUEUE>,
    /// The JavaScript thread of the registration.
    javascript_thread: ThreadId,
    answer: PhantomData<fn() -> Answer>,
}

impl<Argument, Answer, const QUEUE: usize> JsCallback<Argument, Answer, QUEUE>
where
    Argument: ToNapiValue + 'static,
    Answer: FromNapiValue + Send + 'static,
{
    /// Register the package's wrapper `function`. On the JavaScript thread.
    ///
    /// Failure exits: the `napi::Error` of a function that Node-API cannot
    /// turn into a threadsafe function.
    pub fn register(function: &Function<FnArgs<(BigInt, Argument)>, ()>) -> napi::Result<Self> {
        let function = function
            .build_threadsafe_function::<FnArgs<(BigInt, Argument)>>()
            .callee_handled::<false>()
            .weak::<true>()
            .max_queue_size::<QUEUE>()
            .build()?;
        Ok(Self {
            function,
            javascript_thread: std::thread::current().id(),
            answer: PhantomData,
        })
    }

    /// Queue the call of the function with `argument`: the wait for its settle
    /// call. On a core thread. The drop of the wait ends the call: a late take
    /// or settle call finds no call.
    ///
    /// Failure exits: the `CallbackFailure` of a call that is not admitted
    /// or not queued (`NotRun`, `OnJavaScriptThread`, `NodeApiRefused`).
    pub fn start_call(&self, argument: Argument) -> Result<AnswerWait<Answer>, CallbackFailure> {
        self.start_call_of(argument, None)
    }

    /// [`Self::start_call`] for the body of a run: `host_wait`, the wait of the run
    /// for its host, ends when the JavaScript thread takes the call, or with the
    /// call.
    pub fn start_call_of(
        &self,
        argument: Argument,
        host_wait: Option<HostWait>,
    ) -> Result<AnswerWait<Answer>, CallbackFailure> {
        admit(self.javascript_thread, std::thread::current().id())?;
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        let pending = PendingCall::insert(
            call_id,
            self.javascript_thread,
            settler::<Answer>(call_id, sender),
            host_wait,
        )?;
        queued(self.function.call(
            FnArgs::from((bigint_of_u64(call_id), argument)),
            ThreadsafeFunctionCallMode::NonBlocking,
        ))?;
        Ok(AnswerWait { receiver, pending })
    }

    /// Call the function with `argument` and wait for its settle call, as
    /// `wait` says. On a core thread. The drop of the future ends the call
    /// too: a late settle call then finds no pending call.
    ///
    /// Failure exits: the `CallbackFailure` of a call that is not admitted or
    /// not queued (`NotRun`, `OnJavaScriptThread`, `NodeApiRefused`), of a
    /// call that ends with no answer (`NoAnswer` at the bound of `Within`,
    /// `NotRun { envClosing }`), and of an answer that is a throw or does not
    /// read. After `NoAnswer` the function may still run in JavaScript.
    pub async fn call(
        &self,
        argument: Argument,
        wait: CallbackWait,
    ) -> Result<Answer, CallbackFailure> {
        let AnswerWait {
            receiver,
            pending: _pending,
        } = self.start_call(argument)?;
        answer_within(receiver, wait).await
    }

    /// Blocking version of [`Self::call`] for synchronous core traits
    /// (`ValueCodec`, `StoredValueTypeCheck`) invoked from core worker threads.
    pub fn call_sync(&self, argument: Argument) -> Result<Answer, CallbackFailure> {
        let AnswerWait {
            receiver,
            pending: _pending,
        } = self.start_call(argument)?;
        let received = match tokio::runtime::Handle::try_current() {
            Ok(_) => tokio::task::block_in_place(|| receiver.blocking_recv()),
            Err(_) => receiver.blocking_recv(),
        };
        answer_of(received)
    }
}

/// The answer of a call from its channel, within `wait`. The caller keeps the
/// pending entry until this returns, so the end of this future removes it.
async fn answer_within<Answer>(
    receiver: oneshot::Receiver<Result<Answer, CallbackFailure>>,
    wait: CallbackWait,
) -> Result<Answer, CallbackFailure> {
    match wait {
        CallbackWait::NoBound => answer_of(receiver.await),
        CallbackWait::Within(bound) => match tokio::time::timeout(bound, receiver).await {
            Ok(received) => answer_of(received),
            Err(_elapsed) => Err(CallbackFailure::NoAnswer { bound }),
        },
    }
}

/// The wait for the answer of one call ([`JsCallback::start_call`]), with no
/// bound of its own: it ends at the settle call or at the end of the
/// environment. Its drop ends the call.
pub struct AnswerWait<Answer> {
    receiver: oneshot::Receiver<Result<Answer, CallbackFailure>>,
    /// The entry of the call; dropped with the wait.
    pending: PendingCall,
}

impl<Answer> Future for AnswerWait<Answer> {
    type Output = Result<Answer, CallbackFailure>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().receiver)
            .poll(context)
            .map(answer_of)
    }
}

/// What became of a call whose caller leaves it
/// ([`AnswerWait::end_unless_taken`]).
pub enum LeftCall<Answer> {
    /// The JavaScript thread took the call: its function runs until its settle
    /// call, which the wait still gets.
    Runs(AnswerWait<Answer>),
    /// The call ended: its function never starts, or it settled before.
    Ended,
}

impl<Answer> AnswerWait<Answer> {
    /// The caller leaves the call: a call that the JavaScript thread has not
    /// taken ends here. One step against the take call: a function never
    /// starts after its call ended.
    pub fn end_unless_taken(self) -> LeftCall<Answer> {
        let call_id = self.pending.call_id;
        let ended = {
            let mut table = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
            match table.get(&call_id).map(|waiting| waiting.place) {
                Some(CallPlace::Taken) => return LeftCall::Runs(self),
                Some(CallPlace::Queued) | None => table.remove(&call_id),
            }
        };
        drop(ended);
        LeftCall::Ended
    }
}

/// Whether a call on `this_thread` may run: not after the end of the
/// environment of its registration, and not on the JavaScript thread of it.
fn admit(javascript_thread: ThreadId, this_thread: ThreadId) -> Result<(), CallbackFailure> {
    match (
        environment_ended(javascript_thread),
        this_thread == javascript_thread,
    ) {
        (true, _) => Err(CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        }),
        (false, true) => Err(CallbackFailure::OnJavaScriptThread),
        (false, false) => Ok(()),
    }
}

/// Whether Node-API queued the call, by its status. Pure.
fn queued(status: Status) -> Result<(), CallbackFailure> {
    match call_status(status) {
        CallStatus::Queued => Ok(()),
        CallStatus::QueueFull => Err(CallbackFailure::NotRun {
            cause: NotRunCause::QueueFull,
        }),
        CallStatus::Closing => Err(CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        }),
        CallStatus::Refused { status } => Err(CallbackFailure::NodeApiRefused { status }),
    }
}

/// The answer of a call from what its channel received. A settler that was
/// dropped with no settle call means the end of the environment
/// ([`end_pending_calls`]). Pure.
fn answer_of<Answer>(
    received: Result<Result<Answer, CallbackFailure>, oneshot::error::RecvError>,
) -> Result<Answer, CallbackFailure> {
    match received {
        Ok(answer) => answer,
        Err(_settler_dropped) => Err(CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        }),
    }
}

/// End every pending call that waits for `javascript_thread`: drop its
/// settler, so its caller gets `NotRun { envClosing }`. The cleanup hook of
/// the environment of that thread calls it: Node-API drops a queued call at
/// the end of the environment with no answer. The settlers are dropped after
/// the lock is released.
pub fn end_pending_calls(javascript_thread: ThreadId) {
    let ended: Vec<(u64, WaitingCall)> = PENDING
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .extract_if(|_call_id, waiting| waiting.javascript_thread == javascript_thread)
        .collect();
    drop(ended);
}

/// What the settle call of the package brings.
enum Settlement {
    /// The function returned, or its Promise resolved, with `value`, read on
    /// the JavaScript thread of `env`.
    Returned {
        env: sys::napi_env,
        value: sys::napi_value,
    },
    Threw {
        name: String,
        message: String,
    },
}

/// Hands the settlement of one call to its waiting core task.
type Settler = Box<dyn FnOnce(Settlement) + Send>;

/// Where the function of a waiting call stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CallPlace {
    /// The call is in the queue of its JavaScript thread: the function has
    /// not started.
    Queued,
    /// The JavaScript thread took the call: the function runs, or its Promise
    /// is open.
    Taken,
}

/// One call that waits for its settle call.
struct WaitingCall {
    /// The JavaScript thread that must settle it.
    javascript_thread: ThreadId,
    place: CallPlace,
    settler: Settler,
    /// The wait of the run for its host, when the call is the body of a run; until
    /// the call is taken.
    host_wait: Option<HostWait>,
}

static PENDING: LazyLock<Mutex<HashMap<u64, WaitingCall>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static NEXT_CALL_ID: AtomicU64 = AtomicU64::new(1);

/// JavaScript functions that ran when their Rust waiter dropped the call, for
/// example a start hook past its bound. A child that ends while such a
/// function can still run does not wait for its event loop.
static ABANDONED_CALLBACKS: AtomicU64 = AtomicU64::new(0);

/// The calls that were dropped after the JavaScript thread took them and
/// before they settled.
pub(crate) fn abandoned_callbacks() -> u64 {
    ABANDONED_CALLBACKS.load(Ordering::Relaxed)
}

/// The entry of one call in the table of pending calls; the drop removes it.
struct PendingCall {
    call_id: u64,
}

impl PendingCall {
    /// Add the entry of a call that `javascript_thread` must settle, or
    /// refuse with `NotRun { QueueFull }` at the bound.
    fn insert(
        call_id: u64,
        javascript_thread: ThreadId,
        settler: Settler,
        host_wait: Option<HostWait>,
    ) -> Result<Self, CallbackFailure> {
        let mut table = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
        if table.len() >= MAX_PENDING_CALLBACKS {
            return Err(CallbackFailure::NotRun {
                cause: NotRunCause::QueueFull,
            });
        }
        let waiting = WaitingCall {
            javascript_thread,
            place: CallPlace::Queued,
            settler,
            host_wait,
        };
        let _no_earlier_entry = table.insert(call_id, waiting);
        Ok(Self { call_id })
    }
}

impl Drop for PendingCall {
    fn drop(&mut self) {
        let left = PENDING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.call_id);
        match left.map(|waiting| waiting.place) {
            Some(CallPlace::Taken) => {
                let _counted = ABANDONED_CALLBACKS.fetch_add(1, Ordering::Relaxed);
            }
            // The function of a queued call never starts; a settled call has no entry.
            Some(CallPlace::Queued) | None => {}
        }
    }
}

/// The settler of a call that answers an `Answer`.
fn settler<Answer: FromNapiValue + Send + 'static>(
    call_id: u64,
    sender: oneshot::Sender<Result<Answer, CallbackFailure>>,
) -> Settler {
    Box::new(move |settlement| {
        let answer = match settlement {
            Settlement::Returned { env, value } => read_answer::<Answer>(env, value),
            Settlement::Threw { name, message } => Err(CallbackFailure::Threw {
                call_id,
                name,
                message,
            }),
        };
        // The caller may have dropped its future; the answer then has no
        // reader.
        let _no_reader = sender.send(answer);
    })
}

/// Read the answer on the JavaScript thread. A panic of the read is caught:
/// it must not unwind through Node-API.
fn read_answer<Answer: FromNapiValue>(
    env: sys::napi_env,
    value: sys::napi_value,
) -> Result<Answer, CallbackFailure> {
    let read = std::panic::catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `env` and `value` come from the settle call that runs now,
        // on the JavaScript thread of `env`.
        unsafe { Answer::from_napi_value(env, value) }
    }));
    match read {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(error)) => Err(CallbackFailure::AnswerRefused {
            cause: error.to_string(),
        }),
        Err(payload) => Err(CallbackFailure::Panicked {
            cause: take_panic_cause(payload.as_ref()),
        }),
    }
}

/// How a settle call ended.
#[napi(string_enum = "camelCase")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettleOutcome {
    /// The waiting core task got the answer.
    Settled,
    /// No call waits under the id: it ended (its caller dropped it at its
    /// bound), or the id is not one of this process.
    UnknownCall,
}

/// Hand `settlement` to the call `call_id`. The lock is released before the
/// settler runs.
fn settle(call_id: &BigInt, settlement: Settlement) -> Envelope<SettleOutcome> {
    let call_id = match u64_of_bigint("callId", call_id) {
        Ok(call_id) => call_id,
        Err(refusal) => return Envelope::Thrown(refusal.into()),
    };
    let waiting = PENDING
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&call_id);
    match waiting {
        Some(waiting) => {
            (waiting.settler)(settlement);
            Envelope::Value(SettleOutcome::Settled)
        }
        None => Envelope::Value(SettleOutcome::UnknownCall),
    }
}

/// The function of the call `callId` returned `value`, or its Promise
/// resolved with it.
#[napi(
    ts_args_type = "callId: bigint, value: unknown",
    ts_return_type = "NativeEnvelope<SettleOutcome>"
)]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn settle_callback_returned(call_id: BigInt, value: Unknown) -> Envelope<SettleOutcome> {
    sync_call("settle_callback_returned", || {
        let raw = value.value();
        settle(
            &call_id,
            Settlement::Returned {
                env: raw.env,
                value: raw.value,
            },
        )
    })
}

/// The JavaScript thread takes the call `callId`, before it runs the
/// function: `settled` when the core still waits for the call, `unknownCall`
/// when the call ended (its caller left it), so the function must not run.
#[napi(ts_return_type = "NativeEnvelope<SettleOutcome>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn take_callback(call_id: BigInt) -> Envelope<SettleOutcome> {
    sync_call("take_callback", || {
        match u64_of_bigint("callId", &call_id) {
            Ok(call_id) => Envelope::Value(take(call_id)),
            Err(refusal) => Envelope::Thrown(refusal.into()),
        }
    })
}

/// Mark the call `call_id` as taken, when it waits and no take call came
/// before.
fn take(call_id: u64) -> SettleOutcome {
    let mut table = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    let (outcome, host_wait) = match table.get_mut(&call_id) {
        Some(waiting) if waiting.place == CallPlace::Queued => {
            waiting.place = CallPlace::Taken;
            (SettleOutcome::Settled, waiting.host_wait.take())
        }
        Some(_) | None => (SettleOutcome::UnknownCall, None),
    };
    drop(table);
    // The body begins now: a call with the wait of a run is the body of a run. A
    // call that ended before its take runs nothing.
    if host_wait.is_some() {
        note_a_body_began();
    }
    drop(host_wait);
    outcome
}

/// The function of the call `callId` threw, or its Promise rejected. The
/// thrown value stays in the package.
#[napi(ts_return_type = "NativeEnvelope<SettleOutcome>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn settle_callback_threw(
    call_id: BigInt,
    name: String,
    message: String,
) -> Envelope<SettleOutcome> {
    sync_call("settle_callback_threw", || {
        settle(&call_id, Settlement::Threw { name, message })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The child test to run, set in the environment of a child process. The
    /// table of pending calls and the end of the environment are per
    /// process, so the tests that fill or end them run in a child process.
    const CHILD_TEST_ENV: &str = "PERENNIAL_TYPESCRIPT_CALLBACK_CHILD_TEST";

    fn in_child(test: &str) -> bool {
        std::env::var(CHILD_TEST_ENV).is_ok_and(|name| name == test)
    }

    /// Run one test of this binary in a child process and check that it
    /// passed.
    fn assert_child_passed(test: &str) {
        let binary = std::env::current_exe().expect("the test binary has a path");
        let output = std::process::Command::new(binary)
            .args([test, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_TEST_ENV, test)
            .output()
            .expect("the child test process runs");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(&format!("test {test} ... ok")), "{stdout}");
    }

    /// A pending call of a `String` answer, with its receiver.
    fn pending_call() -> (
        PendingCall,
        oneshot::Receiver<Result<String, CallbackFailure>>,
    ) {
        let (sender, receiver) = oneshot::channel();
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let pending = PendingCall::insert(
            call_id,
            std::thread::current().id(),
            settler::<String>(call_id, sender),
            None,
        )
        .expect("the table has room");
        (pending, receiver)
    }

    #[test]
    fn abandoned_count_child() {
        if !in_child("call::callback::tests::abandoned_count_child") {
            return;
        }
        let (queued, _receiver) = pending_call();
        drop(queued);
        assert_eq!(
            abandoned_callbacks(),
            0,
            "the function of a queued call never starts"
        );
        let (taken, _receiver) = pending_call();
        assert_eq!(take(taken.call_id), SettleOutcome::Settled);
        drop(taken);
        assert_eq!(
            abandoned_callbacks(),
            1,
            "the function of a taken call runs on"
        );
    }

    #[test]
    fn only_a_dropped_call_that_was_taken_counts_as_abandoned() {
        assert_child_passed("call::callback::tests::abandoned_count_child");
    }

    /// A pending call of the body of a run: it holds the wait of the run for
    /// its host.
    fn pending_body_call() -> (
        PendingCall,
        oneshot::Receiver<Result<String, CallbackFailure>>,
    ) {
        let (sender, receiver) = oneshot::channel();
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let host_wait = perennial_core::host::RunCancelSignal::default().waits_for_its_host();
        let pending = PendingCall::insert(
            call_id,
            std::thread::current().id(),
            settler::<String>(call_id, sender),
            Some(host_wait),
        )
        .expect("the table has room");
        (pending, receiver)
    }

    #[test]
    fn body_note_child() {
        use perennial_core::frame_protocol::{body_in_process, BodyInProcess};
        if !in_child("call::callback::tests::body_note_child") {
            return;
        }
        let (other, _receiver) = pending_call();
        assert_eq!(take(other.call_id), SettleOutcome::Settled);
        assert_eq!(
            body_in_process(),
            BodyInProcess::NoneBegan,
            "a call that is no body"
        );
        let (ended, _receiver) = pending_body_call();
        let ended_id = ended.call_id;
        drop(ended);
        assert_eq!(take(ended_id), SettleOutcome::UnknownCall);
        assert_eq!(
            body_in_process(),
            BodyInProcess::NoneBegan,
            "a body call that ended first"
        );
        let (body, _receiver) = pending_body_call();
        assert_eq!(take(body.call_id), SettleOutcome::Settled);
        assert_eq!(
            body_in_process(),
            BodyInProcess::OneBegan,
            "the take of a body call"
        );
    }

    /// The JavaScript thread begins the body of a run when it takes its call, so
    /// the take notes a body in the child. A call that is no body, or a body
    /// call that ended before its take, notes none. Before, the core noted the
    /// body when it queued the call.
    #[test]
    fn the_take_of_the_call_of_a_body_notes_a_body_in_the_child() {
        assert_child_passed("call::callback::tests::body_note_child");
    }

    #[test]
    fn a_second_take_and_a_take_of_an_ended_call_find_no_call() {
        let (pending, _receiver) = pending_call();
        let call_id = pending.call_id;
        assert_eq!(take(call_id), SettleOutcome::Settled);
        assert_eq!(take(call_id), SettleOutcome::UnknownCall);
        drop(pending);
        let (ended, _receiver) = pending_call();
        let ended_id = ended.call_id;
        drop(ended);
        assert_eq!(take(ended_id), SettleOutcome::UnknownCall);
    }

    /// The wait of a pending call of a `String` answer, with its call id.
    fn answer_wait() -> (AnswerWait<String>, u64) {
        let (pending, receiver) = pending_call();
        let call_id = pending.call_id;
        (AnswerWait { receiver, pending }, call_id)
    }

    /// The settle call of a function that threw `message`.
    fn settle_threw(call_id: u64, message: &str) -> Envelope<SettleOutcome> {
        settle(
            &bigint_of_u64(call_id),
            Settlement::Threw {
                name: "Error".to_owned(),
                message: message.to_owned(),
            },
        )
    }

    #[test]
    fn a_queued_call_that_its_caller_leaves_ends_and_its_function_never_starts() {
        let (wait, call_id) = answer_wait();
        assert!(matches!(wait.end_unless_taken(), LeftCall::Ended));
        assert_eq!(take(call_id), SettleOutcome::UnknownCall);
    }

    #[tokio::test]
    async fn a_taken_call_that_its_caller_leaves_goes_on_to_its_settle_call() {
        let (wait, call_id) = answer_wait();
        assert_eq!(take(call_id), SettleOutcome::Settled);
        let LeftCall::Runs(wait) = wait.end_unless_taken() else {
            panic!("the function of a taken call runs");
        };
        assert_eq!(
            settle_threw(call_id, "late"),
            Envelope::Value(SettleOutcome::Settled)
        );
        assert_eq!(
            wait.await,
            Err(CallbackFailure::Threw {
                call_id,
                name: "Error".to_owned(),
                message: "late".to_owned(),
            })
        );
    }

    #[test]
    fn a_settled_call_that_its_caller_leaves_is_ended() {
        let (wait, call_id) = answer_wait();
        assert_eq!(take(call_id), SettleOutcome::Settled);
        assert_eq!(
            settle_threw(call_id, "boom"),
            Envelope::Value(SettleOutcome::Settled)
        );
        assert!(matches!(wait.end_unless_taken(), LeftCall::Ended));
    }

    const TEST_WAIT_BOUND: Duration = Duration::from_secs(30);

    #[tokio::test(start_paused = true)]
    async fn a_call_within_its_bound_gets_its_answer() {
        let (sender, receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        let _sent = sender.send(Ok("pong".to_owned()));
        assert_eq!(
            answer_within(receiver, CallbackWait::Within(TEST_WAIT_BOUND)).await,
            Ok("pong".to_owned())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_with_no_answer_at_its_bound_ends_with_no_answer() {
        let (_sender, receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        let started = tokio::time::Instant::now();
        assert_eq!(
            answer_within(receiver, CallbackWait::Within(TEST_WAIT_BOUND)).await,
            Err(CallbackFailure::NoAnswer {
                bound: TEST_WAIT_BOUND
            })
        );
        assert!(started.elapsed() >= TEST_WAIT_BOUND);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_with_no_bound_waits_past_any_bound_for_its_answer() {
        let (sender, receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        let late = tokio::spawn(async move {
            tokio::time::sleep(TEST_WAIT_BOUND * 100).await;
            let _sent = sender.send(Ok("late".to_owned()));
        });
        assert_eq!(
            answer_within(receiver, CallbackWait::NoBound).await,
            Ok("late".to_owned())
        );
        late.await.expect("the sender task ends");
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_call_at_its_bound_removes_its_pending_entry() {
        let (pending, receiver) = pending_call();
        let call_id = pending.call_id;
        let ended = answer_within(receiver, CallbackWait::Within(TEST_WAIT_BOUND)).await;
        assert_eq!(
            ended,
            Err(CallbackFailure::NoAnswer {
                bound: TEST_WAIT_BOUND
            })
        );
        drop(pending);
        assert_eq!(
            settle(
                &bigint_of_u64(call_id),
                Settlement::Threw {
                    name: "Error".to_owned(),
                    message: "late".to_owned(),
                },
            ),
            Envelope::Value(SettleOutcome::UnknownCall)
        );
    }

    #[test]
    fn a_queued_call_passes() {
        assert_eq!(queued(Status::Ok), Ok(()));
    }

    #[test]
    fn a_full_queue_is_not_run_queue_full() {
        assert_eq!(
            queued(Status::QueueFull),
            Err(CallbackFailure::NotRun {
                cause: NotRunCause::QueueFull
            })
        );
    }

    #[test]
    fn a_closing_function_is_not_run_env_closing() {
        assert_eq!(
            queued(Status::Closing),
            Err(CallbackFailure::NotRun {
                cause: NotRunCause::EnvClosing
            })
        );
    }

    #[test]
    fn another_status_is_a_node_api_refusal_not_a_retry() {
        assert_eq!(
            queued(Status::GenericFailure),
            Err(CallbackFailure::NodeApiRefused {
                status: Status::GenericFailure
            })
        );
    }

    #[test]
    fn a_call_on_the_javascript_thread_is_refused() {
        let this_thread = std::thread::current().id();
        assert_eq!(
            admit(this_thread, this_thread),
            Err(CallbackFailure::OnJavaScriptThread)
        );
    }

    #[test]
    fn a_call_on_another_thread_is_admitted() {
        let javascript_thread = std::thread::spawn(|| std::thread::current().id())
            .join()
            .expect("the thread ends");
        assert_eq!(
            admit(javascript_thread, std::thread::current().id()),
            Ok(())
        );
    }

    #[test]
    fn closed_environment_child() {
        if !in_child("call::callback::tests::closed_environment_child") {
            return;
        }
        let (pending, receiver) = pending_call();
        let ended_thread = std::thread::current().id();
        let other_thread = std::thread::spawn(|| std::thread::current().id())
            .join()
            .expect("the thread ends");
        let (other_sender, mut other_receiver) =
            oneshot::channel::<Result<String, CallbackFailure>>();
        let other_call = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let other_pending = PendingCall::insert(
            other_call,
            other_thread,
            settler::<String>(other_call, other_sender),
            None,
        )
        .expect("the table has room");
        crate::process_core::environment::environment_closed(ended_thread);
        // The call of the other JavaScript thread still waits, and a new call into it is admitted.
        assert_eq!(
            other_receiver.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
        assert_eq!(admit(other_thread, ended_thread), Ok(()));
        drop(other_pending);
        assert_eq!(
            admit(ended_thread, other_thread),
            Err(CallbackFailure::NotRun {
                cause: NotRunCause::EnvClosing
            })
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a test runtime starts");
        assert_eq!(
            answer_of(runtime.block_on(receiver)),
            Err(CallbackFailure::NotRun {
                cause: NotRunCause::EnvClosing
            })
        );
        assert!(PENDING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty());
        drop(pending);
    }

    #[test]
    fn the_end_of_an_environment_ends_the_pending_calls_of_its_thread_only() {
        assert_child_passed("call::callback::tests::closed_environment_child");
    }

    #[test]
    fn table_bound_child() {
        if !in_child("call::callback::tests::table_bound_child") {
            return;
        }
        let pending: Vec<PendingCall> = (0..MAX_PENDING_CALLBACKS)
            .map(|_| pending_call().0)
            .collect();
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let (sender, _receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        assert_eq!(
            PendingCall::insert(
                call_id,
                std::thread::current().id(),
                settler::<String>(call_id, sender),
                None,
            )
            .err(),
            Some(CallbackFailure::NotRun {
                cause: NotRunCause::QueueFull
            })
        );
        drop(pending);
        assert!(PENDING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty());
    }

    #[test]
    fn the_table_past_its_bound_refuses_with_queue_full() {
        assert_child_passed("call::callback::tests::table_bound_child");
    }

    #[test]
    fn a_throw_reaches_the_waiting_task_with_its_call_id() {
        let (sender, mut receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let pending = PendingCall::insert(
            call_id,
            std::thread::current().id(),
            settler::<String>(call_id, sender),
            None,
        )
        .expect("the table has room");
        assert_eq!(
            settle(
                &bigint_of_u64(call_id),
                Settlement::Threw {
                    name: "TypeError".to_owned(),
                    message: "x is not a function".to_owned(),
                },
            ),
            Envelope::Value(SettleOutcome::Settled)
        );
        assert_eq!(
            receiver.try_recv().expect("the answer arrived"),
            Err(CallbackFailure::Threw {
                call_id,
                name: "TypeError".to_owned(),
                message: "x is not a function".to_owned(),
            })
        );
        drop(pending);
    }

    #[test]
    fn a_settle_call_of_an_ended_call_finds_no_pending_call() {
        let call_id = NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let (sender, _receiver) = oneshot::channel::<Result<String, CallbackFailure>>();
        let pending = PendingCall::insert(
            call_id,
            std::thread::current().id(),
            settler::<String>(call_id, sender),
            None,
        )
        .expect("the table has room");
        drop(pending);
        assert_eq!(
            settle(
                &bigint_of_u64(call_id),
                Settlement::Threw {
                    name: "Error".to_owned(),
                    message: "late".to_owned(),
                },
            ),
            Envelope::Value(SettleOutcome::UnknownCall)
        );
    }

    #[test]
    fn a_negative_call_id_is_a_client_defect() {
        let envelope = settle(
            &BigInt::from(-1_i128),
            Settlement::Threw {
                name: "Error".to_owned(),
                message: "x".to_owned(),
            },
        );
        assert!(
            matches!(
                envelope,
                Envelope::Thrown(crate::call::thrown::NativeThrown::ClientDefect { ref subject, .. })
                    if subject == "callId"
            ),
            "{envelope:?}"
        );
    }
}
