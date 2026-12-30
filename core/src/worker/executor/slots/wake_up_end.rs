//! The end of one wake-up that the worker sent to a pool: the one closed
//! type of how it ended ([`WakeUpEnd`]), and its answer ([`WakeUpAnswer`]),
//! which gives exactly one end to the submitter.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::child_exit::WakeUpExitShare;
use super::dispatch::NotRunCause;
use crate::worker::executor::protocol::{ProcessId, WakeUpEndNotWrittenFrame, WakeUpFrame};
use perennial_core_durable::host::running_body::wake_up_report::WakeUpEndedFrame;

/// How one wake-up sent to a pool ended.
#[derive(Debug, Clone, PartialEq)]
pub enum WakeUpEnd {
    /// The wake-up never reached a child: the pools stop or failed, or the
    /// registry of held wake-ups closed. Its run is still begun by this
    /// worker, and no child ran it.
    NotDispatched(NotRunCause),
    /// The child committed the end of the wake-up.
    Ended(WakeUpEndedFrame),
    /// The child ended the wake-up and could not commit its end: the worker
    /// writes the end that the frame names.
    EndNotWritten(WakeUpEndNotWrittenFrame),
    /// The child has no code of the workflow version of the wake-up, and ran
    /// nothing of it. Its run is still begun by this worker.
    CodeMissing,
    /// The child exited, or the worker killed it, while it held the wake-up
    /// with no end of its own: its share of the report of the exit. The exit
    /// was seen, or it was not seen until the seat lease of the child ended
    /// ([`super::SeatLeaseBound`]).
    LostWithChild(WakeUpExitShare),
    /// The worker stops while the exit of the killed child is not seen: the
    /// child may still run the wake-up, so nothing is written. A reaper
    /// releases it after the worker is declared dead.
    EndUnknown { pid: ProcessId },
    /// A fresh-process confirmation that its begin did not begin: the begin
    /// took another case of its closed set (the run ended, was quarantined
    /// at its crash limit, the claim was lost, ...) and wrote what that
    /// case owes. No child ran it, and nothing more is owed.
    NotBegun,
}

/// The future of the begin of a fresh-process confirmation.
pub type ConfirmationBeginFuture = Pin<Box<dyn Future<Output = ConfirmationBegin> + Send>>;

/// What the begin of a fresh-process confirmation gave.
#[derive(Debug)]
pub enum ConfirmationBegin {
    /// The confirmation began: its run frame goes to the fresh child.
    Begun(Box<WakeUpFrame>),
    /// The begin ran no wake-up and wrote what its case owes.
    NotBegun,
}

/// A fresh-process confirmation (the wake-up after a loss in a reused
/// child, seat end 16) that this worker claimed and did not begin: the
/// isolated slot that takes it begins it only once its fresh child is
/// ready, so a confirmation that never reaches a child was never begun.
pub struct BeginOnReady {
    workflow_run_id: Uuid,
    begin: Box<dyn FnOnce() -> ConfirmationBeginFuture + Send>,
}

impl BeginOnReady {
    /// The confirmation of `workflow_run_id`, begun by `begin`.
    pub fn new(
        workflow_run_id: Uuid,
        begin: Box<dyn FnOnce() -> ConfirmationBeginFuture + Send>,
    ) -> Self {
        Self {
            workflow_run_id,
            begin,
        }
    }

    pub fn workflow_run_id(&self) -> Uuid {
        self.workflow_run_id
    }

    /// Begins the confirmation: the slot calls it once its fresh child is
    /// ready.
    pub(super) async fn begin(self) -> ConfirmationBegin {
        (self.begin)().await
    }
}

impl std::fmt::Debug for BeginOnReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BeginOnReady")
            .field("workflow_run_id", &self.workflow_run_id)
            .finish()
    }
}

/// What a wake-up queued on an isolated slot carries.
#[derive(Debug)]
pub(super) enum WakeUpWork {
    /// A begun wake-up: its run frame.
    Begun(WakeUpFrame),
    /// A fresh-process confirmation that the slot begins on its fresh
    /// child.
    BeginOnReady(BeginOnReady),
}

impl WakeUpWork {
    pub(super) fn workflow_run_id(&self) -> Uuid {
        match self {
            Self::Begun(frame) => frame.workflow_run_id,
            Self::BeginOnReady(begin) => begin.workflow_run_id(),
        }
    }
}

/// What a submitted wake-up gave.
#[derive(Debug)]
pub enum SubmittedWakeUp {
    /// The wake-up waits for a seat; its end comes on the receiver, exactly
    /// once.
    Queued(oneshot::Receiver<WakeUpEnd>),
    /// The wake-up never reached a child.
    NotDispatched(NotRunCause),
}

/// The answer to one submitted wake-up. Exactly one end reaches the
/// submitter: the one sent, or the fallback when the slot ends without
/// sending one (no child took it: the pools stop; a child took it: its end
/// is not known).
pub(super) struct WakeUpAnswer {
    sender: Option<oneshot::Sender<WakeUpEnd>>,
    fallback: WakeUpEnd,
}

impl WakeUpAnswer {
    pub(super) fn new(sender: oneshot::Sender<WakeUpEnd>) -> Self {
        Self {
            sender: Some(sender),
            fallback: WakeUpEnd::NotDispatched(NotRunCause::PoolStopping),
        }
    }

    /// The run frame goes to the child `pid`: from now on, an answer that
    /// never comes means that the end is not known.
    pub(super) fn child_took_it(&mut self, pid: ProcessId) {
        self.fallback = WakeUpEnd::EndUnknown { pid };
    }

    /// Sends `end` to the submitter. A submitter that went away needs no
    /// end.
    pub(super) fn send(mut self, end: WakeUpEnd) {
        if let Some(sender) = self.sender.take() {
            let _unread: Result<(), WakeUpEnd> = sender.send(end);
        }
    }
}

impl Drop for WakeUpAnswer {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _unread: Result<(), WakeUpEnd> = sender.send(self.fallback.clone());
        }
    }
}

/// The end of one submitted wake-up: the end its pool sent, or at once for
/// a wake-up that never reached a child.
///
/// # Panics
///
/// When the pool dropped the answer with no end: every answer sends one,
/// from its drop when the slot ends without one.
pub async fn wake_up_end(submitted: SubmittedWakeUp) -> WakeUpEnd {
    match submitted {
        SubmittedWakeUp::NotDispatched(cause) => WakeUpEnd::NotDispatched(cause),
        SubmittedWakeUp::Queued(receiver) => match receiver.await {
            Ok(end) => end,
            Err(closed) => panic!("a submitted wake-up got no end from its pool: {closed}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A wake-up that no child took ends as not dispatched; one that a
    /// child took and that the slot dropped has an unknown end; a sent end
    /// is the end.
    #[tokio::test]
    async fn each_answer_gives_exactly_one_end() {
        let (sender, receiver) = oneshot::channel();
        drop(WakeUpAnswer::new(sender));
        assert_eq!(
            wake_up_end(SubmittedWakeUp::Queued(receiver)).await,
            WakeUpEnd::NotDispatched(NotRunCause::PoolStopping)
        );
        let pid = ProcessId::new(42).expect("a pid");
        let (sender, receiver) = oneshot::channel();
        let mut answer = WakeUpAnswer::new(sender);
        answer.child_took_it(pid);
        drop(answer);
        assert_eq!(
            wake_up_end(SubmittedWakeUp::Queued(receiver)).await,
            WakeUpEnd::EndUnknown { pid }
        );
        let (sender, receiver) = oneshot::channel();
        WakeUpAnswer::new(sender).send(WakeUpEnd::NotDispatched(NotRunCause::QueueFull));
        assert_eq!(
            wake_up_end(SubmittedWakeUp::Queued(receiver)).await,
            WakeUpEnd::NotDispatched(NotRunCause::QueueFull)
        );
    }
}
