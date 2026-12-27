//! The stage of a client and the one connect that every waiting call shares.
//!
//! A client is `NotConnected`, `Connecting`, `Connected` or `Closed`. The first
//! call that finds `NotConnected` starts one connect on a task of its own, on
//! the runtime of the process: the calls of a client may come from several
//! runtimes, and the connect goes on when the runtime of its first caller
//! ends or stands still. Every call that comes meanwhile waits for its result
//! on a watch channel. A caller that drops its future does not stop the
//! connect. A connect that failed, or whose task panicked, is not kept: the
//! stage goes back to `NotConnected`, and the next call starts a new attempt.
//! `close` stops a connect that runs and closes what it built.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;
use std::future::{poll_fn, Future};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::broker::connect::{
    connect_until_stopped, ConnectEnd, ConnectingProcess, ProcessConnectError,
};
use crate::broker::pools::CloseOutcome as PoolsCloseOutcome;
use crate::check::CheckedClient;
use crate::client::connected::SchemaCheckRefused;
use crate::client::{Connected, ConnectedScope};
use crate::core::value_codec::{NoValueCodec, ValueCodec};
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::process_runtime::spawn_on_process_runtime;
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{defect_of_panic, CoreComponent, DefectSubject, HorsiesDefect};
use crate::worker::from_manifest::{AppCodec, AppDefinitions};

/// The stage of one client.
pub(crate) enum ClientStage {
    /// No connect ran, or the last one failed. The next call connects.
    NotConnected,
    /// One connect runs on a task of its own.
    Connecting(ConnectAttempt),
    /// The client is connected.
    Connected(Arc<Connected>),
    /// `close` ran. A later call is a defect.
    Closed,
}

/// The connect that runs now.
pub(crate) struct ConnectAttempt {
    /// Fires when `close` ends the attempt.
    stop: CancellationToken,
    /// The task that runs the attempt. `close` waits for it.
    task: JoinHandle<AttemptEnd>,
    /// The result for the calls that wait.
    result: watch::Receiver<ConnectResult>,
}

/// How the task of an attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptEnd {
    /// The attempt settled the stage (it connected, or it failed and the
    /// stage went back to `NotConnected`): the task holds nothing open.
    NothingLeftOpen,
    /// `close` ended the attempt, and the task closed what it built.
    ClosedByClose(PoolsCloseOutcome),
}

/// What the calls that wait for a connect get.
#[derive(Clone)]
pub(crate) enum ConnectResult {
    /// The connect runs.
    Pending,
    /// The client is connected.
    Done(Arc<Connected>),
    /// The attempt failed with this failure. The failure holds no subject:
    /// each waiting call gives its own.
    Failed(Failure),
    /// The attempt met a database that was never installed (no schema
    /// `horsies`, or an empty one). The failure is the one that a call refuses
    /// with; a call whose answer needs no schema answers instead.
    NeverInstalled(Failure),
    /// The attempt panicked with this defect. Each waiting call raises it.
    Defect(HorsiesDefect),
    /// `close` ended the attempt.
    StoppedByClose,
}

/// How long a call waits for a connect that runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectWait {
    /// The call has no bound of its own: it waits as long as the connect
    /// takes, which its pool bounds limit.
    ForConnectBound,
    /// The call waits at most this long, then answers
    /// `TransientError(DATABASE_POOL_WAIT_TIMED_OUT)`. The connect goes on
    /// for the other calls.
    UpTo(Duration),
}

impl ConnectWait {
    /// The connect wait of a call that waits `length` for its answer: it
    /// waits for the connect at most that long. A wait of zero reads the
    /// current answer once, which needs the connect, so it keeps the
    /// connect bounds of the pools. Pure.
    pub const fn of_wait(length: Duration) -> Self {
        match length.is_zero() {
            true => Self::ForConnectBound,
            false => Self::UpTo(length),
        }
    }
}

/// Why a call has no connected client.
#[derive(Debug)]
pub(crate) enum NotConnected {
    /// The attempt that the call waited for failed, or no attempt started
    /// because the runtime of the process cannot be used.
    AttemptFailed(Failure),
    /// The attempt that the call waited for met a database that was never
    /// installed.
    NeverInstalled(Failure),
    /// The call waited for its bound and the connect still ran.
    BoundPassed,
    /// `close` ended the call's wait, or the client was closed already.
    Closed,
    /// The attempt panicked with this defect. The stage is `NotConnected`
    /// again, so a later call connects.
    Defect(HorsiesDefect),
    /// The task of the attempt ended with no result: its runtime stopped. The
    /// stage is `NotConnected` again, so a later call connects.
    AttemptLost,
    /// The client connected earlier, and its schema check refuses the call.
    SchemaCheck(SchemaCheckRefused),
}

/// The stage cell and the facts that an attempt needs.
pub(crate) struct StageCell {
    stage: Mutex<ClientStage>,
}

impl StageCell {
    /// A cell in the stage `NotConnected`.
    pub(crate) fn new() -> StageCell {
        StageCell {
            stage: Mutex::new(ClientStage::NotConnected),
        }
    }

    /// The stage, locked. A poisoned lock is a lock that a panic left: the
    /// stage is a plain enum, so it still holds a stage.
    pub(crate) fn lock(&self) -> MutexGuard<'_, ClientStage> {
        self.stage.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `close` ran.
    pub(crate) fn is_closed(&self) -> bool {
        matches!(&*self.lock(), ClientStage::Closed)
    }

    /// Takes the stage and puts `Closed` in its place.
    pub(crate) fn take_for_close(&self) -> ClientStage {
        std::mem::replace(&mut *self.lock(), ClientStage::Closed)
    }
}

/// The count of the registered names that `definitions` hold: an upper bound
/// of the names that a client caches (tasks, queues, retention classes,
/// published values, run limits).
pub(crate) fn name_capacity_of(definitions: &AppDefinitions) -> usize {
    let task_names: usize = definitions
        .tasks
        .iter()
        .map(|task| 1 + usize::from(task.queue_name().is_some()) + task.published_value_names.len())
        .sum();
    let workflow_names: usize = definitions
        .workflows
        .iter()
        .map(|workflow| workflow.published_value_names.len())
        .sum();
    definitions
        .retention_classes
        .len()
        .saturating_add(definitions.run_limits.len())
        .saturating_add(task_names)
        .saturating_add(workflow_names)
        .saturating_add(definitions.workflow_versions.len())
}

/// The app codec of `codec` as the value codec of a connected client.
pub(crate) fn value_codec_of(codec: &AppCodec) -> Arc<dyn ValueCodec> {
    match codec {
        AppCodec::PlainValues => Arc::new(NoValueCodec),
        AppCodec::Codec(codec) => Arc::clone(codec),
    }
}

/// The site of the statements of a connect: they read, so a lost reply is a
/// lost connection. The conversion reads no call name.
fn connect_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The shared parts of a client that a connect attempt and a close both read.
pub(crate) struct ClientShared {
    pub(crate) checked: CheckedClient,
    /// Shared with the attempts of the worker of the client: their
    /// `attempt.app` calls need the client open.
    pub(crate) stage: Arc<StageCell>,
    /// The value of [`ClientShared::detached`], after its first call.
    detached: OnceLock<Arc<Connected>>,
}

impl ClientShared {
    /// The shared parts of the client of `checked`, in the stage
    /// `NotConnected`.
    pub(crate) fn of(checked: CheckedClient) -> ClientShared {
        ClientShared {
            checked,
            stage: Arc::new(StageCell::new()),
            detached: OnceLock::new(),
        }
    }

    /// The connected value with the app codec and no horsies connection: an
    /// outbox call uses the caller's connection only. The first call builds
    /// it, and every later call of the client shares it: its codec and its
    /// name capacity come from `checked`, which never changes.
    pub(crate) fn detached(&self) -> Arc<Connected> {
        Arc::clone(self.detached.get_or_init(|| {
            Arc::new(Connected::detached(
                value_codec_of(&self.checked.config().codec),
                name_capacity_of(self.checked.definitions()),
            ))
        }))
    }
}

/// Starts the attempt of `call`, when the stage is `NotConnected`, and the
/// receiver that waits for it.
///
/// Errors: the failure of a runtime of the process that cannot be used; no
/// attempt runs then.
fn start_attempt(shared: &Arc<ClientShared>, call: CallName) -> Result<ConnectAttempt, Failure> {
    let (sender, receiver) = watch::channel(ConnectResult::Pending);
    let stop = CancellationToken::new();
    let attempt = run_attempt(Arc::clone(shared), call, stop.clone(), sender);
    let task = spawn_on_process_runtime(attempt)
        .map_err(|refusal| refusal.failure(&connect_site(call)))?;
    Ok(ConnectAttempt {
        stop,
        task,
        result: receiver,
    })
}

/// An attempt that runs. Its drop puts the stage back to `NotConnected` when
/// the stage still holds the attempt: its task ended before it settled the
/// stage.
///
/// The task makes it at its first poll, never before the spawn: a refused
/// spawn drops the attempt under the stage lock, and this drop takes that lock.
struct RunningAttempt {
    stage: Arc<StageCell>,
    /// The channel of the attempt: each attempt has its own.
    result: watch::Receiver<ConnectResult>,
}

impl Drop for RunningAttempt {
    fn drop(&mut self) {
        let mut stage = self.stage.lock();
        let holds_this_attempt = match &*stage {
            ClientStage::Connecting(attempt) => attempt.result.same_channel(&self.result),
            ClientStage::NotConnected | ClientStage::Connected(_) | ClientStage::Closed => false,
        };
        if holds_this_attempt {
            *stage = ClientStage::NotConnected;
        }
    }
}

/// The output of `future`, or the payload of its panic.
async fn output_or_panic<F: Future>(future: F) -> Result<F::Output, Box<dyn Any + Send>> {
    let mut future = Box::pin(future);
    poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(polled) => polled.map(Ok),
            Err(payload) => Poll::Ready(Err(payload)),
        },
    )
    .await
}

/// The task of one attempt: connect, then settle the stage and tell the
/// waiting calls.
///
/// # Panics
///
/// When the connect panicked: the panic goes on, after the waiting calls got
/// its defect.
async fn run_attempt(
    shared: Arc<ClientShared>,
    call: CallName,
    stop: CancellationToken,
    sender: watch::Sender<ConnectResult>,
) -> AttemptEnd {
    // Dropped before `sender`: a call that sees the attempt lost finds the
    // stage `NotConnected`.
    let running = RunningAttempt {
        stage: Arc::clone(&shared.stage),
        result: sender.subscribe(),
    };
    let connect = connect_until_stopped(
        shared.checked.config().connect(),
        shared.checked.family(),
        ConnectingProcess::App,
        &stop,
    );
    let ended = match output_or_panic(connect).await {
        Ok(ended) => ended,
        Err(payload) => {
            let edge = DefectSubject::Component(CoreComponent::ClientHandle);
            let defect = defect_of_panic(payload, edge);
            drop(running);
            sender.send_replace(ConnectResult::Defect(defect.clone()));
            // `resume_unwind` runs no panic hook: the hook ran at the panic.
            resume_unwind(Box::new(defect));
        }
    };
    let (result, end) = match ended {
        Ok(ConnectEnd::Connected(connection)) => {
            let connected = Arc::new(Connected::new(
                ConnectedScope::Client(connection),
                value_codec_of(&shared.checked.config().codec),
                name_capacity_of(shared.checked.definitions()),
            ));
            settle_connected(&shared, connected).await
        }
        Ok(ConnectEnd::Stopped { pools }) => (
            ConnectResult::StoppedByClose,
            AttemptEnd::ClosedByClose(pools),
        ),
        Err(error) => {
            let never_installed = matches!(error, ProcessConnectError::SchemaMissing);
            settle_failed(&shared, error.failure(&connect_site(call)), never_installed)
        }
    };
    sender.send_replace(result);
    end
}

/// The stage after a connect succeeded: `Connected`, or, when `close` ran
/// meanwhile, the pools of the connection are closed.
async fn settle_connected(
    shared: &ClientShared,
    connected: Arc<Connected>,
) -> (ConnectResult, AttemptEnd) {
    let closed_meanwhile = {
        let mut stage = shared.stage.lock();
        match &*stage {
            ClientStage::Closed => true,
            ClientStage::Connecting(_) | ClientStage::NotConnected | ClientStage::Connected(_) => {
                *stage = ClientStage::Connected(Arc::clone(&connected));
                false
            }
        }
    };
    match closed_meanwhile {
        false => (ConnectResult::Done(connected), AttemptEnd::NothingLeftOpen),
        true => {
            let closed = connected.close_own_pools().await;
            let pools = match closed {
                crate::client::connected::OwnPoolsClosed::Closed(outcome) => outcome,
                crate::client::connected::OwnPoolsClosed::NoneOwned => {
                    PoolsCloseOutcome::AlreadyIdle
                }
            };
            (
                ConnectResult::StoppedByClose,
                AttemptEnd::ClosedByClose(pools),
            )
        }
    }
}

/// The stage after a connect failed: back to `NotConnected` (a failure is not
/// kept), unless `close` ran meanwhile.
fn settle_failed(
    shared: &ClientShared,
    failure: Failure,
    never_installed: bool,
) -> (ConnectResult, AttemptEnd) {
    let mut stage = shared.stage.lock();
    match &*stage {
        ClientStage::Closed => (ConnectResult::StoppedByClose, AttemptEnd::NothingLeftOpen),
        ClientStage::Connecting(_) | ClientStage::NotConnected | ClientStage::Connected(_) => {
            *stage = ClientStage::NotConnected;
            let result = match never_installed {
                true => ConnectResult::NeverInstalled(failure),
                false => ConnectResult::Failed(failure),
            };
            (result, AttemptEnd::NothingLeftOpen)
        }
    }
}

/// The connected client for `call`: the one that exists, or the result of the
/// one connect that runs, or of a new one.
///
/// After the stage gave a connected client, a client that was connected
/// checks its schema chain ([`Connected::check_schema`]).
///
/// Errors: [`NotConnected`].
pub(crate) async fn connected_for(
    shared: &Arc<ClientShared>,
    call: CallName,
    wait: ConnectWait,
) -> Result<Arc<Connected>, NotConnected> {
    let connected = connected_stage_for(shared, call, wait).await?;
    connected
        .check_schema()
        .await
        .map_err(NotConnected::SchemaCheck)?;
    Ok(connected)
}

/// The connected client of the stage for `call`, with no schema check.
///
/// Errors: [`NotConnected`] but [`NotConnected::SchemaCheck`].
pub(crate) async fn connected_stage_for(
    shared: &Arc<ClientShared>,
    call: CallName,
    wait: ConnectWait,
) -> Result<Arc<Connected>, NotConnected> {
    let mut receiver = {
        let mut stage = shared.stage.lock();
        match &*stage {
            ClientStage::Connected(connected) => return Ok(Arc::clone(connected)),
            ClientStage::Closed => return Err(NotConnected::Closed),
            ClientStage::Connecting(attempt) => attempt.result.clone(),
            ClientStage::NotConnected => {
                let attempt = start_attempt(shared, call).map_err(NotConnected::AttemptFailed)?;
                let receiver = attempt.result.clone();
                *stage = ClientStage::Connecting(attempt);
                receiver
            }
        }
    };
    let waited = wait_for_result(&mut receiver);
    let result = match wait {
        ConnectWait::ForConnectBound => waited.await,
        ConnectWait::UpTo(bound) => match tokio::time::timeout(bound, waited).await {
            Ok(result) => result,
            Err(_elapsed) => return Err(NotConnected::BoundPassed),
        },
    };
    match result {
        Some(ConnectResult::Done(connected)) => Ok(connected),
        Some(ConnectResult::Failed(failure)) => Err(NotConnected::AttemptFailed(failure)),
        Some(ConnectResult::NeverInstalled(failure)) => Err(NotConnected::NeverInstalled(failure)),
        Some(ConnectResult::Defect(defect)) => Err(NotConnected::Defect(defect)),
        Some(ConnectResult::StoppedByClose) => Err(NotConnected::Closed),
        Some(ConnectResult::Pending) | None => Err(NotConnected::AttemptLost),
    }
}

/// The first result of the attempt that is not `Pending`; `None` when the
/// task dropped its sender with no result.
async fn wait_for_result(receiver: &mut watch::Receiver<ConnectResult>) -> Option<ConnectResult> {
    match receiver
        .wait_for(|result| !matches!(result, ConnectResult::Pending))
        .await
    {
        Ok(result) => Some(result.clone()),
        Err(_sender_dropped) => None,
    }
}

impl ConnectAttempt {
    /// Ends the attempt: fires its stop, waits for its task, and gives how it
    /// ended.
    ///
    /// # Panics
    ///
    /// When the task of the attempt panicked: the panic goes on.
    pub(crate) async fn end_by_close(self) -> AttemptEnd {
        self.stop.cancel();
        match self.task.await {
            Ok(end) => end,
            Err(joined) => match joined.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(_cancelled) => AttemptEnd::NothingLeftOpen,
            },
        }
    }
}

#[cfg(test)]
mod tests;
