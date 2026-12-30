//! The parent side of the attempt relay: where the `attempt_call` frames of a
//! child go, and how the parent runs and answers them.
//!
//! The reader task of each child channel gives such a frame to its
//! [`ChannelRelay`] before the frame reaches the inbox, as it does for the
//! `notice_events` frames. The relay never waits in the reader: it starts one
//! task for the call and goes back to the socket. The frames about runs and
//! the calls of the bodies never wait for each other.
//!
//! Six guards hold:
//! 1. Order: the child writes every control frame before a call frame (its
//!    frame writer), so a control frame waits behind at most one call frame.
//! 2. Calls in flight: a seat occupant has at most
//!    [`ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT`] calls that wait for a reply. A
//!    child that sends one more breaks the protocol, and the channel ends it.
//! 3. The pool: the parent runs calls under a semaphore of
//!    [`ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER`] ([`WorkerAttemptCalls`]), on
//!    batch checkouts, which cannot take the connections that the worker pool
//!    keeps free.
//! 4. Orphans: a call whose run ends while it waits for its place never runs
//!    ([`RelayEnd::RunEndedFirst`]) and gets the reply `parent_defect`, as a call
//!    that comes after the end of its run. The parent runs each call that has its place
//!    to its end, and the reply goes to the child also when the run ended before:
//!    a thread that outlives its attempt can wait for it, and the child drops a
//!    reply that nobody waits for. A reply for a child that exited is dropped and
//!    logged. A write call commits or not as one transaction, and it commits only
//!    while the attempt holds its claim ([`perennial_core_db::db::claim_of_call`]): after the
//!    end of the attempt it answers `ATTEMPT_LOST_CLAIM`.
//! 5. The answer: each call that a child sent gets one reply, or its child ends.
//!    The child waits for it with no time limit of its own: only the parent knows
//!    whether the call can still run. A runner that panics is answered with
//!    `parent_defect`.
//! 6. The socket: a reply waits for the writers before it, and it is written
//!    or its child ends. A child that does not take the frame within the write
//!    bound is killed ([`ReplyNotSent::Stalled`]).
//!
//! The fence of a call is the parent's: the slot admits each run it sends
//! ([`Admissions::admit`]) with the facts of its claim, and the admission ends
//! with the run. A call of a run that is not admitted gets the reply
//! `parent_defect` and nothing runs. That holds for a call that an earlier
//! attempt of the same task run left behind in the child: an occupant names one
//! claim ([`AttemptOccupant`]), so the call does not find the admission of the
//! attempt that runs there.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::worker::executor::protocol::{
    AttemptCallFrame, AttemptOccupant, AttemptReply, ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
use perennial_core_model::caught_future::caught;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::child_sizing::relay_places;
use perennial_core_model::core::config::child_sizing::ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::lifecycle::{AttemptFence, AttemptFenceError};
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::events::AttemptNumber;
use perennial_core_operations::client_calls::attempt::{AttemptApp, AttemptHandle};
use perennial_core_operations::operations::wire::families::attempts::run_attempt_wire;
use perennial_core_operations::operations::wire::WireCall;
use perennial_core_operations::operations::{CallOrigin, QueuedAttempt};
use perennial_core_store::broker::connected::Connected;

/// How a relayed call ended in the parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayEnd {
    /// The call ran: the reply for the child.
    Reply(AttemptReply),
    /// The run of the call ended while the call waited for its place: nothing
    /// ran.
    RunEndedFirst,
}

/// The future of one relayed call in the parent.
pub type AttemptCallFuture<'a> = Pin<Box<dyn Future<Output = RelayEnd> + Send + 'a>>;

/// The runner of the relayed calls of a worker.
pub trait AttemptCalls: Send + Sync {
    /// Runs `call` as the attempt of `run` and gives the reply for the
    /// child. It never fails: a refusal of the operation is a reply, and a
    /// defect that the call or the parent met is [`AttemptReply::ParentDefect`]
    /// after the runner logged it. A call that waits for its place when
    /// `run_ended` is cancelled does not run.
    fn run(
        &self,
        run: QueuedAttempt,
        call: WireCall,
        run_ended: CancellationToken,
    ) -> AttemptCallFuture<'_>;
}

/// What a channel does with an `attempt_call` frame of its child.
#[derive(Clone)]
pub enum AttemptRoute {
    /// The child makes no relayed call (the handler child): a frame that
    /// comes is a protocol violation.
    NotServed,
    /// The calls go to the runner.
    Served(Arc<dyn AttemptCalls>),
}

impl std::fmt::Debug for AttemptRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotServed => formatter.write_str("AttemptRoute::NotServed"),
            Self::Served(_) => formatter.write_str("AttemptRoute::Served"),
        }
    }
}

/// The facts that one admitted run holds for its calls.
struct Admitted {
    run: QueuedAttempt,
    in_flight: AtomicUsize,
    /// Cancelled when the run ends.
    ended: CancellationToken,
}

/// The runs that the parent holds on one child, by occupant.
#[derive(Clone, Default)]
pub struct Admissions {
    held: Arc<Mutex<HashMap<AttemptOccupant, Arc<Admitted>>>>,
}

impl Admissions {
    fn lock(&self) -> MutexGuard<'_, HashMap<AttemptOccupant, Arc<Admitted>>> {
        // A poisoned lock means a panic while the table was held; the table
        // is still a valid value.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Admits the run `run` of `occupant`. The admission ends when the
    /// returned guard drops, which the slot does when the run ends.
    pub fn admit(&self, occupant: AttemptOccupant, run: QueuedAttempt) -> Admission {
        let admitted = Arc::new(Admitted {
            run,
            in_flight: AtomicUsize::new(0),
            ended: CancellationToken::new(),
        });
        let _replaced = self.lock().insert(occupant, Arc::clone(&admitted));
        Admission {
            admissions: self.clone(),
            occupant,
            admitted,
        }
    }

    fn find(&self, occupant: AttemptOccupant) -> Option<Arc<Admitted>> {
        self.lock().get(&occupant).cloned()
    }

    /// How many runs are admitted now.
    #[cfg(any(test, feature = "test-support"))]
    pub fn count(&self) -> usize {
        self.lock().len()
    }
}

/// The admission of one run: its calls run while this lives.
pub struct Admission {
    admissions: Admissions,
    occupant: AttemptOccupant,
    admitted: Arc<Admitted>,
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.admitted.ended.cancel();
        let mut held = self.admissions.lock();
        let still_this = held
            .get(&self.occupant)
            .is_some_and(|current| Arc::ptr_eq(current, &self.admitted));
        if still_this {
            let _removed = held.remove(&self.occupant);
        }
    }
}

/// The attempt of a run frame, with the output limit of its task and its step. Pure.
///
/// Errors: [`AttemptFenceError`] when the claim generation, the worker id or
/// the attempt number is outside the fence's range: the frame is built from a
/// begun claim, so the slot treats it as a defect of its own.
pub fn attempt_of_frame(
    task_id: uuid::Uuid,
    claim_generation: i64,
    worker_id: i32,
    attempt: AttemptNumber,
    tree_root: perennial_core_model::core::value_codec::CodecRoot,
    output_limit: perennial_core_model::core::task::OutputLimit,
    step: LoggedStep,
) -> Result<QueuedAttempt, AttemptFenceError> {
    let number = i16::try_from(attempt.get()).map_err(|_over| {
        AttemptFenceError::AttemptOutOfRange(i16::try_from(attempt.get()).unwrap_or(i16::MAX))
    })?;
    let fence = AttemptFence::new(task_id, claim_generation, worker_id, number)?;
    Ok(QueuedAttempt {
        fence,
        tree_root,
        output_limit,
        step,
    })
}

/// The facts of a run frame that fence its calls, and the step that the log
/// records of its calls name.
#[derive(Debug, Clone, Copy)]
pub struct RunFenceFacts {
    pub occupant: AttemptOccupant,
    pub claim_generation: i64,
    pub worker_id: i32,
    pub attempt: AttemptNumber,
    pub tree_root: perennial_core_model::core::value_codec::CodecRoot,
    pub output_limit: perennial_core_model::core::task::OutputLimit,
    pub step: LoggedStep,
}

/// `held` with the calls of the run admitted for as long as `held` lives.
/// Facts outside the range of a fence (a claim that no begun attempt has)
/// are logged as an error and admit nothing: each call of the run then gets
/// the reply `parent_defect`.
pub fn admit_run(
    held: crate::worker::cancel_router::HeldDispatch,
    admissions: &Admissions,
    facts: RunFenceFacts,
) -> crate::worker::cancel_router::HeldDispatch {
    let task_id = facts.occupant.task_id();
    let attempt = attempt_of_frame(
        task_id,
        facts.claim_generation,
        facts.worker_id,
        facts.attempt,
        facts.tree_root,
        facts.output_limit,
        facts.step,
    );
    match attempt {
        Ok(attempt) => held.with_admission(admissions.admit(facts.occupant, attempt)),
        Err(refused) => {
            tracing::error!(
                task_run_id = %task_id,
                attempt = facts.attempt.get(),
                workflow_run_id = facts.step.run_field(),
                step_seq = facts.step.seq_field(),
                refused = %refused,
                "the claim of a run is outside the range of a fence; its relayed calls are not run",
            );
            held
        }
    }
}

/// Why the relay of a channel refuses a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::worker::executor) enum RelayViolation {
    /// The child made a call, and it makes none.
    NotServed,
    /// More calls of one occupant wait than the bound allows.
    CallsOverBound,
}

/// What the relay did with a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::worker::executor) enum Accepted {
    /// The call runs on a task of its own.
    Started,
    /// The run of the call is not admitted: the child got the reply
    /// `parent_defect`.
    NotAdmitted,
    /// The child broke the protocol.
    Violation(RelayViolation),
}

/// How a reply that the parent computed is delivered.
pub(in crate::worker::executor) trait ReplyLine:
    Clone + Send + Sync + 'static
{
    /// Writes `frame` to the child. `Err`: the child is gone, or it did not
    /// take the frame and was killed for it.
    fn send(
        &self,
        frame: crate::worker::executor::protocol::AttemptReplyFrame,
    ) -> Pin<Box<dyn Future<Output = Result<(), ReplyNotSent>> + Send + '_>>;
}

/// Why a reply was not written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::worker::executor) enum ReplyNotSent {
    /// The channel of the child is closed.
    ChannelGone,
    /// The write failed: the child closed its socket.
    WriteFailed(String),
    /// The child did not take the frame within the write bound. A part of the
    /// frame can be on its socket, so the line killed the child.
    Stalled,
}

/// The relay of one channel.
#[derive(Clone)]
pub(in crate::worker::executor) struct ChannelRelay<L: ReplyLine> {
    route: AttemptRoute,
    admissions: Admissions,
    line: L,
    pid: u32,
}

impl<L: ReplyLine> ChannelRelay<L> {
    pub(in crate::worker::executor) fn new(
        route: AttemptRoute,
        admissions: Admissions,
        line: L,
        pid: u32,
    ) -> Self {
        Self {
            route,
            admissions,
            line,
            pid,
        }
    }

    /// Takes one `attempt_call` frame. It never waits.
    pub(in crate::worker::executor) fn accept(&self, call: AttemptCallFrame) -> Accepted {
        let AttemptRoute::Served(runner) = &self.route else {
            return Accepted::Violation(RelayViolation::NotServed);
        };
        let Some(admitted) = self.admissions.find(call.occupant) else {
            self.answer_not_admitted(&call);
            return Accepted::NotAdmitted;
        };
        let waiting = admitted.in_flight.fetch_add(1, Ordering::SeqCst);
        if waiting >= ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
            let _back = admitted.in_flight.fetch_sub(1, Ordering::SeqCst);
            return Accepted::Violation(RelayViolation::CallsOverBound);
        }
        let task = RunningCall {
            runner: Arc::clone(runner),
            admitted,
            line: self.line.clone(),
            pid: self.pid,
        };
        let _call_task = tokio::spawn(task.run(call));
        Accepted::Started
    }

    /// Answers a call of a run that is not admitted with `parent_defect`.
    fn answer_not_admitted(&self, call: &AttemptCallFrame) {
        tracing::warn!(
            pid = self.pid,
            task_run_id = %call.occupant.task_id(),
            // The worker holds no run for this call, and the frame names no
            // attempt and no step.
            attempt = tracing::field::Empty,
            workflow_run_id = tracing::field::Empty,
            step_seq = tracing::field::Empty,
            call_id = call.call_id.get(),
            "a child made a relayed call for a run that the worker does not hold; \
             nothing ran, and the child got a parent defect",
        );
        let line = self.line.clone();
        let frame = crate::worker::executor::protocol::AttemptReplyFrame::new(
            call.call_id,
            &AttemptReply::ParentDefect,
        );
        let _answer_task = tokio::spawn(async move {
            if let Err(not_sent) = line.send(frame).await {
                tracing::debug!(
                    ?not_sent,
                    "the reply of a call of an unheld run was not written"
                );
            }
        });
    }
}

/// One call that runs on its own task.
struct RunningCall<L: ReplyLine> {
    runner: Arc<dyn AttemptCalls>,
    admitted: Arc<Admitted>,
    line: L,
    pid: u32,
}

impl<L: ReplyLine> RunningCall<L> {
    /// Runs the call to its end, then answers it, also when the run ended.
    async fn run(self, call: AttemptCallFrame) {
        let call_id = call.call_id;
        let task_id = call.occupant.task_id();
        let run = self.admitted.run;
        let end = caught(
            self.runner
                .run(run, call.into_call(), self.admitted.ended.clone()),
        )
        .await;
        let _done = self.admitted.in_flight.fetch_sub(1, Ordering::SeqCst);
        let reply = match end {
            Ok(RelayEnd::Reply(reply)) => reply,
            Ok(RelayEnd::RunEndedFirst) => {
                tracing::warn!(
                    pid = self.pid,
                    task_run_id = %task_id,
                    attempt = run.fence.attempt,
                    workflow_run_id = run.step.run_field(),
                    step_seq = run.step.seq_field(),
                    call_id = call_id.get(),
                    "the run of a relayed call ended while the call waited for its place; \
                     nothing ran, and the child got a parent defect",
                );
                AttemptReply::ParentDefect
            }
            Err(panicked) => {
                tracing::error!(
                    pid = self.pid,
                    task_run_id = %task_id,
                    attempt = run.fence.attempt,
                    workflow_run_id = run.step.run_field(),
                    step_seq = run.step.seq_field(),
                    call_id = call_id.get(),
                    defect = %panicked.0,
                    "the runner of a relayed call panicked; the child gets a parent defect",
                );
                AttemptReply::ParentDefect
            }
        };
        let frame = crate::worker::executor::protocol::AttemptReplyFrame::new(call_id, &reply);
        if let Err(not_sent) = self.line.send(frame).await {
            tracing::warn!(
                pid = self.pid,
                task_run_id = %task_id,
                attempt = run.fence.attempt,
                workflow_run_id = run.step.run_field(),
                step_seq = run.step.seq_field(),
                call_id = call_id.get(),
                not_sent = ?not_sent,
                "the child of a relayed call is gone; the reply is dropped",
            );
        }
    }
}

/// The runner of a worker: its calls run on the pool of the worker parent,
/// under a semaphore of [`relay_places`] places: at most
/// [`ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER`], and never more than the batch
/// work of the pool may hold. A call waits for a place and fails nothing; the
/// end of its run ends the wait.
pub struct WorkerAttemptCalls {
    connected: Arc<Connected>,
    family: ClientFamily,
    faults: FaultSeam,
    app: AttemptApp,
    permits: Semaphore,
}

impl WorkerAttemptCalls {
    /// The runner on `connected` (the pools of the worker parent, whose main
    /// pool has `pool_connections` connections). The text of each refusal
    /// follows the client family `family`. The `attempt.app` operations of the
    /// calls build from the facts of `app`.
    pub fn new(
        connected: Arc<Connected>,
        pool_connections: u32,
        family: ClientFamily,
        faults: FaultSeam,
        app: AttemptApp,
    ) -> Self {
        Self {
            connected,
            family,
            faults,
            app,
            permits: Semaphore::new(
                usize::try_from(relay_places(pool_connections))
                    .unwrap_or(ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER),
            ),
        }
    }

    /// The calls that run at once and the calls that wait for a place, for a
    /// test of the guard.
    #[cfg(any(test, feature = "test-support"))]
    pub fn free_places(&self) -> usize {
        self.permits.available_permits()
    }

    async fn run_one(
        &self,
        run: QueuedAttempt,
        call: WireCall,
        run_ended: CancellationToken,
    ) -> RelayEnd {
        // The end of the run is asked first: a call whose place comes free with
        // the end of its run does not run.
        let place = tokio::select! {
            biased;
            () = run_ended.cancelled() => return RelayEnd::RunEndedFirst,
            place = self.permits.acquire() => place,
        };
        let Ok(_place) = place else {
            tracing::error!("the semaphore of the relayed calls is closed");
            return RelayEnd::Reply(AttemptReply::ParentDefect);
        };
        let handle = AttemptHandle::direct(
            CallOrigin::Attempt(run),
            Arc::clone(&self.connected),
            self.faults.clone(),
        )
        .serving_app(self.app.clone());
        match caught(run_attempt_wire(call, &handle, self.family)).await {
            Ok(reply) => RelayEnd::Reply(AttemptReply::Reply(reply)),
            Err(panicked) => {
                tracing::error!(
                    task_run_id = %run.fence.task_run_id,
                    attempt = run.fence.attempt,
                    workflow_run_id = run.step.run_field(),
                    step_seq = run.step.seq_field(),
                    defect = %panicked.0,
                    "a relayed call ended in a defect; the child gets a parent defect",
                );
                RelayEnd::Reply(AttemptReply::ParentDefect)
            }
        }
    }
}

impl AttemptCalls for WorkerAttemptCalls {
    fn run(
        &self,
        run: QueuedAttempt,
        call: WireCall,
        run_ended: CancellationToken,
    ) -> AttemptCallFuture<'_> {
        Box::pin(self.run_one(run, call, run_ended))
    }
}
