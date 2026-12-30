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

use crate::client_calls::connect_stage::StageCell;
use crate::client_calls::guarded_call::{admitted_subject, check_open};
use crate::operations::wire::families::attempts::app::run_app_here;
use crate::operations::wire::families::attempts::relayed::read_reply;
use crate::operations::wire::families::attempts::run_attempt_wire;
use crate::operations::wire::operation::{
    AttemptAppOperation, BuildCaller, BuildContext, BuildFacts, DefaultsFrom,
};
use crate::operations::wire::run::wire_call_of;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{
    dispatch, AttemptOwnOperation, CallCopy, CallMode, CallName, CallOrigin, CoreOperation,
    RelayedCall,
};
use perennial_core_db::db::claim_of_call::{with_claim_of_call, ClaimOfCall, ClaimOfInlineStep};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
    RefusalSubject, SubjectTarget,
};
use perennial_core_store::broker::connected::Connected;

/// What the link to the worker parent gave for one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayOutcome {
    /// The parent ran the call: its answer or the refusal of the operation.
    Reply(WireReply),
    /// The metadata and the values of this call do not fit one frame. Nothing
    /// was sent, and the parent does not know of the call.
    DoesNotFitAFrame(WireCall),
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

/// What an attempt reads of the client that serves its worker, to admit and
/// build the operations of `attempt.app` (a send, a start, a state read, a
/// command): a closed list of facts.
///
/// The worker takes them from its client. A child that runs a wake-up holds no
/// client: it takes them from its init frame, for the inline steps of the
/// wake-up.
#[derive(Clone)]
pub struct AttemptAppFacts {
    /// What the builds of the operations read.
    build: BuildFacts,
    /// The connections that the calls run on.
    connections: AttemptConnections,
}

/// Whose connections the `attempt.app` calls of an attempt use.
#[derive(Clone)]
enum AttemptConnections {
    /// Those of the client of a test runtime, at this stage: a call after its
    /// close is a defect.
    OfTestClient(Arc<StageCell>),
    /// Those of the worker, which it opens itself and keeps until its drain
    /// ended. A close of the client that serves the worker changes nothing for
    /// its running attempts.
    OfWorker,
}

impl AttemptAppFacts {
    /// The facts `build` of the client of a test runtime whose stage is `stage`.
    pub(crate) fn of_test_client(build: BuildFacts, stage: Arc<StageCell>) -> Self {
        Self {
            build,
            connections: AttemptConnections::OfTestClient(stage),
        }
    }

    /// The facts `build` of the client that serves the worker of the attempt, in
    /// the worker itself and in its children.
    pub(crate) fn of_worker(build: BuildFacts) -> Self {
        Self {
            build,
            connections: AttemptConnections::OfWorker,
        }
    }

    /// What the builds of the operations read.
    pub(crate) fn build_facts(&self) -> BuildFacts {
        self.build
    }

    /// What the build of a call reads that an attempt makes on `connected`
    /// under the claim `origin`.
    pub(crate) fn build_context<'a>(
        &self,
        origin: CallOrigin,
        connected: &'a Connected,
    ) -> BuildContext<'a> {
        BuildContext {
            connected,
            facts: self.build,
            caller: BuildCaller::Attempt { origin },
            defaults: DefaultsFrom::TheRegistry,
        }
    }

    /// The subject of the call `call` for an attempt, after the check that
    /// the connections of a test runtime are open and the check of turned-off sends and starts.
    ///
    /// The guards of a client
    /// ([`check_call_guards`](crate::client::check_call_guards)) do not apply:
    /// they stop the use of a client in a task child, and an attempt uses no
    /// client of its process.
    ///
    /// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
    pub(crate) fn admitted_subject(
        &self,
        call: CallName,
        target: SubjectTarget,
    ) -> Result<RefusalSubject, Refusal> {
        match &self.connections {
            AttemptConnections::OfTestClient(stage) => check_open(stage, call),
            AttemptConnections::OfWorker => {}
        }
        admitted_subject(self.build.sends_and_starts, call, target)
    }
}

/// Whether a client serves the worker of an attempt, and so its `attempt.app`.
#[derive(Clone)]
pub enum AttemptApp {
    /// A client serves the worker of the attempt: its `attempt.app` calls
    /// run.
    OfClient(AttemptAppFacts),
    /// No client serves the attempt (a worker that tests start without
    /// one): a call of `attempt.app` is the defect of an operation that the
    /// attempt does not reach.
    NoClient,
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
        app: AttemptApp,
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

/// The parts of an attempt that runs its operations in this process.
pub(crate) struct AttemptHere<'a> {
    /// The claim that the body runs under: the origin of each of its calls.
    pub(crate) origin: CallOrigin,
    pub(crate) connected: &'a Arc<Connected>,
    pub(crate) app: &'a AttemptApp,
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
                app: AttemptApp::NoClient,
            },
        }
    }

    /// This attempt with `app` for its `attempt.app` operations. A relayed
    /// attempt builds none in its own process: the worker parent does.
    pub fn serving_app(self, app: AttemptApp) -> AttemptHandle {
        match self.transport {
            AttemptTransport::Direct {
                fence,
                connected,
                faults,
                ..
            } => AttemptHandle {
                transport: AttemptTransport::Direct {
                    fence,
                    connected,
                    faults,
                    app,
                },
            },
            relay @ AttemptTransport::Relay(_) => AttemptHandle { transport: relay },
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

    /// Runs `op`, an operation of the attempt itself (`WriteOutput`,
    /// `PublishFromAttempt`, `ReadPublishedFromAttempt`), as this attempt:
    /// through `dispatch`, with the fence of the attempt as the origin of the
    /// call. A refusal is a value; a defect panics with a [`PerennialDefect`]
    /// payload.
    ///
    /// On an attempt that runs in a task child, the value goes to the worker
    /// parent as its own request ([`AttemptOwnOperation::relayed_call`]) and
    /// the reply is read back. An operation of `attempt.app` does not enter
    /// here: it enters with its request, through [`AttemptHandle::run_app`].
    /// A built value of such an operation does not typecheck:
    ///
    /// ```compile_fail,E0277
    /// use perennial_core::client::AttemptHandle;
    /// use perennial_core::operations::reads::ReadTaskPublished;
    ///
    /// async fn rejected(handle: &AttemptHandle, built: ReadTaskPublished) {
    ///     let _answer = handle.run(built).await;
    /// }
    /// ```
    pub async fn run<O: AttemptOwnOperation>(&self, op: O) -> Result<O::Answer, Refusal> {
        match &self.transport {
            AttemptTransport::Direct { .. } => self.run_here(op).await,
            AttemptTransport::Relay(link) => {
                let RelayedCall { call, read } = op.relayed_call();
                read(relayed_reply(link, call, ClientFamily::Rust).await)
            }
        }
    }

    /// Runs the operation `O` of `attempt.app` (a send, a start, a published
    /// read, a command) from its typed request, as this attempt.
    ///
    /// A direct attempt builds the operation from `request` with its
    /// [`AttemptApp`], and runs it with the origin of the attempt. An attempt
    /// that runs in a task child writes the request, relays it, and reads
    /// the typed answer, or the refusal, of the worker parent.
    ///
    /// Errors: the refusal of the call, or of its build. A defect panics with
    /// a [`PerennialDefect`] payload.
    pub async fn run_app<O: AttemptAppOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, Refusal> {
        match &self.transport {
            AttemptTransport::Direct { .. } => run_app_here::<O>(self, request).await,
            AttemptTransport::Relay(link) => {
                let call = wire_call_of::<O>(&request);
                let reply = relayed_reply(link, call, ClientFamily::Rust).await;
                read_reply::<O::Answer>(reply)
            }
        }
    }

    /// Runs `op` in this process as this attempt.
    ///
    /// The attempt must run in this process. The caller chose `op` among the
    /// operations that `attempt.app` reaches (the wire entry checks it); a
    /// relayed attempt reaches it through its parent: this is a defect.
    pub(crate) async fn run_here<O: CoreOperation>(&self, op: O) -> Result<O::Answer, Refusal> {
        match &self.transport {
            AttemptTransport::Direct {
                fence,
                connected,
                faults,
                ..
            } => {
                let mode = CallMode {
                    origin: *fence,
                    copy: CallCopy::First,
                };
                dispatch(connected, op, mode, faults).await
            }
            AttemptTransport::Relay(_) => raise_relay_defect(ContractDefect::RelayedAttemptRanHere),
        }
    }

    /// Runs `op`, a call of `attempt.app` that writes, in this process as this
    /// attempt. No transaction of the call commits after the attempt lost its
    /// claim: the end, the retry and the release of the attempt come wholly
    /// before the call or wholly after it.
    ///
    /// Errors: the refusal of the call; `AttemptLostClaim` when the attempt no
    /// longer holds its claim at the commit, with nothing written.
    pub(crate) async fn run_writing_call<O: CoreOperation>(
        &self,
        op: O,
    ) -> Result<O::Answer, Refusal> {
        match claim_of(self.here().origin) {
            Some(claim) => with_claim_of_call(claim, self.run_here(op)).await,
            None => self.run_here(op).await,
        }
    }

    /// The parts of this attempt, which runs in this process. A relayed
    /// attempt is a defect here.
    pub(crate) fn here(&self) -> AttemptHere<'_> {
        match &self.transport {
            AttemptTransport::Direct {
                fence,
                connected,
                app,
                ..
            } => AttemptHere {
                origin: *fence,
                connected,
                app,
            },
            AttemptTransport::Relay(_) => raise_relay_defect(ContractDefect::RelayedAttemptRanHere),
        }
    }

    /// Runs one call in its wire form as this attempt. The text of the
    /// argument of a refusal follows the client family `family`. A refusal is
    /// a [`WireReply::Refused`]. A defect panics with a [`PerennialDefect`]
    /// payload.
    ///
    /// On a relayed attempt the parent reads and runs the call, so `family`
    /// is the family of the parent: the call carries it in neither frame. A
    /// call that does not fit a frame is refused here, for `family` too.
    pub fn run_wire(&self, call: WireCall, family: ClientFamily) -> EntryFuture<'_, WireReply> {
        Box::pin(self.reply_of_attempt_call(call, family))
    }

    /// The body of [`Self::run_wire`].
    async fn reply_of_attempt_call(&self, call: WireCall, family: ClientFamily) -> WireReply {
        match &self.transport {
            AttemptTransport::Direct { .. } => run_attempt_wire(call, self, family).await,
            AttemptTransport::Relay(link) => relayed_reply(link, call, family).await,
        }
    }
}

/// The claim that the writes of a call from `origin` stand on; the app holds
/// none. Pure.
fn claim_of(origin: CallOrigin) -> Option<ClaimOfCall> {
    match origin {
        CallOrigin::App => None,
        CallOrigin::Attempt(attempt) => Some(ClaimOfCall::Attempt(attempt.fence)),
        CallOrigin::InlineStep(step) => Some(ClaimOfCall::InlineStep(ClaimOfInlineStep {
            workflow_run_id: step.workflow_run.uuid(),
            worker_id: step.wake_up.worker_id,
            claim_generation: step.wake_up.claim_generation,
            step_task_run_id: step.step_task_run.uuid(),
        })),
    }
}

/// The reply to `call`: the one of the worker parent, or the refusal for the
/// client family `family` of a call that does not fit a frame. A call that the
/// parent could not run, and a link that ended, are defects.
async fn relayed_reply(link: &RelayLink, call: WireCall, family: ClientFamily) -> WireReply {
    match link.calls.call(call).await {
        RelayOutcome::Reply(reply) => reply,
        RelayOutcome::DoesNotFitAFrame(call) => {
            crate::operations::wire::families::attempts::refuse_large_call(&call, family)
        }
        RelayOutcome::ParentDefect => raise_relay_defect(ContractDefect::RelayedCallFailedInParent),
        RelayOutcome::LinkEnded => raise_relay_defect(ContractDefect::RelayLinkEnded),
    }
}

/// Raises the defect `what` of the relay.
fn raise_relay_defect(what: ContractDefect) -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::ChildHost),
        cause: DefectCause::ContractBroken { what },
    }
    .raise()
}
