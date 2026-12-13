//! The attempt of a running body: its fence and the path of its calls.
//!
//! One type serves every body that has an attempt: a queued attempt in a test
//! runtime, an inline step in a wake-up child, and a queued attempt in a task
//! child. The first two run their calls in this process
//! ([`AttemptTransport::Direct`]). A task child opens no database connection,
//! so its calls travel to the worker parent in frames
//! ([`AttemptTransport::Relay`]) and the parent runs them with the fence that
//! it holds for the run.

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
use std::sync::Arc;

use crate::broker::client_family::ClientFamily;
use crate::client::{Connected, FaultSeam};
use crate::operations::wire::families::attempts::run_attempt_wire;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{dispatch, CallCopy, CallMode, CallOrigin, NoWaitOperation};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect, Refusal,
};

/// What the link to the worker parent gave for one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayOutcome {
    /// The parent ran the call: its answer or the refusal of the operation.
    Reply(WireReply),
    /// The parent could not run the call and logged why.
    ParentDefect,
    /// The link ended before the reply came: the process is ending.
    LinkEnded,
}

/// The future of one relayed call.
pub type RelayFuture<'a> = Pin<Box<dyn Future<Output = RelayOutcome> + Send + 'a>>;

/// The calls of one run over the link to the worker parent. Each call waits
/// for its place (a bounded number of calls of one run wait for a reply at
/// once), travels in one frame, and waits for the one frame that answers it.
pub trait RelayCalls: Send + Sync {
    /// Sends `call` to the parent and waits for its reply.
    fn call(&self, call: WireCall) -> RelayFuture<'_>;
}

/// The link of one run to the worker parent.
#[derive(Clone)]
pub struct RelayLink {
    calls: Arc<dyn RelayCalls>,
}

impl RelayLink {
    /// The link that makes its calls through `calls`.
    pub fn new(calls: Arc<dyn RelayCalls>) -> Self {
        Self { calls }
    }
}

/// How the operations of an attempt reach the database.
#[derive(Clone)]
pub enum AttemptTransport {
    /// The operation runs in this process on `connected`: a test runtime, and
    /// an inline step in a wake-up child. `fence` is the origin of every
    /// call.
    Direct {
        fence: CallOrigin,
        connected: Arc<Connected>,
        faults: FaultSeam,
    },
    /// The call goes to the worker parent in a frame. The parent builds the
    /// fence of the call from the facts that it holds for the run: the child
    /// carries none.
    Relay(RelayLink),
}

/// Where the fence of an attempt is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldFence {
    /// In this process: the origin of every call of the attempt.
    Here(CallOrigin),
    /// In the worker parent, which builds it for each call.
    InWorkerParent,
}

/// The attempt of a running body: its fence and its transport.
#[derive(Clone)]
pub struct AttemptHandle {
    transport: AttemptTransport,
}

impl AttemptHandle {
    /// The attempt that runs its operations in this process on `connected`,
    /// fenced by `fence`, under the fault seam `faults`.
    pub fn direct(
        fence: CallOrigin,
        connected: Arc<Connected>,
        faults: FaultSeam,
    ) -> AttemptHandle {
        AttemptHandle {
            transport: AttemptTransport::Direct {
                fence,
                connected,
                faults,
            },
        }
    }

    /// The attempt of a task child: its calls travel over `link`.
    pub fn relayed(link: RelayLink) -> AttemptHandle {
        AttemptHandle {
            transport: AttemptTransport::Relay(link),
        }
    }

    /// Where the fence of the attempt is.
    pub fn fence(&self) -> HeldFence {
        match &self.transport {
            AttemptTransport::Direct { fence, .. } => HeldFence::Here(*fence),
            AttemptTransport::Relay(_) => HeldFence::InWorkerParent,
        }
    }

    /// Runs `op` as this attempt: through `dispatch`, with the fence of the
    /// attempt as the origin of the call. A refusal is a value; a defect
    /// panics with a [`HorsiesDefect`] payload.
    ///
    /// Only an attempt that runs in this process takes a typed operation. A
    /// call over the relay is a wire call ([`AttemptHandle::run_wire`]); a
    /// typed one on a relayed attempt is the defect `TypedCallOverRelay`.
    pub async fn run<O: NoWaitOperation>(&self, op: O) -> Result<O::Answer, Refusal> {
        match &self.transport {
            AttemptTransport::Direct {
                fence,
                connected,
                faults,
            } => {
                let mode = CallMode {
                    origin: *fence,
                    copy: CallCopy::First,
                };
                dispatch(connected, op, mode, faults).await
            }
            AttemptTransport::Relay(_) => raise_relay_defect(ContractDefect::TypedCallOverRelay),
        }
    }

    /// Runs one call in its wire form as this attempt. The text of the
    /// argument of a refusal follows the client family `family`. A refusal is
    /// a [`WireReply::Refused`]. A defect panics with a [`HorsiesDefect`]
    /// payload.
    ///
    /// On a relayed attempt the parent reads and runs the call, so `family`
    /// is the family of the parent: the call carries it in neither frame.
    pub async fn run_wire(&self, call: WireCall, family: ClientFamily) -> WireReply {
        match &self.transport {
            AttemptTransport::Direct { .. } => run_attempt_wire(call, self, family).await,
            AttemptTransport::Relay(link) => match link.calls.call(call).await {
                RelayOutcome::Reply(reply) => reply,
                RelayOutcome::ParentDefect => {
                    raise_relay_defect(ContractDefect::RelayedCallFailedInParent)
                }
                RelayOutcome::LinkEnded => raise_relay_defect(ContractDefect::RelayLinkEnded),
            },
        }
    }
}

/// Raises the defect `what` of the relay.
fn raise_relay_defect(what: ContractDefect) -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::ChildHost),
        cause: DefectCause::ContractBroken { what },
    }
    .raise()
}
