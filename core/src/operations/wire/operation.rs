//! How an operation crosses the wire: its name, its request, its build.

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

use serde_json::Value;

use crate::check::CheckedClient;
use crate::client::{AttemptHandle, ConnectWait, Connected, IdClock};
use crate::operations::wire::read::ReadWire;
use crate::operations::wire::write::WriteWire;
use crate::operations::{CallerOperation, CoreOperation};
use crate::refusal::{Failure, Refusal, SubjectTarget};
use crate::workflow_engine::durable::database_step::DatabaseStepTx;

/// Who may run an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReachedFrom {
    /// The app: `ClientCore::run_wire`.
    AppOnly,
    /// The app, and the body of an attempt through the relay (a
    /// `NoWaitOperation`).
    AppAndAttempt,
}

/// Whether a wire operation changes database state. A client reads it to
/// decide what the cancel of a caller does: a read is dropped (nothing
/// changed); a write runs on to its end (its outcome is not lost).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireCallKind {
    /// Reads and waits: no statement of the operation changes database state.
    Read,
    /// Commands and sends: the operation may change database state.
    Write,
}

/// What a build of an operation reads: the connected client, its checked
/// inputs and its id clock.
pub struct BuildContext<'a> {
    pub connected: &'a Connected,
    pub checked: &'a CheckedClient,
    pub ids: IdClock,
    /// The run that makes the call: the task run of an attempt or an inline
    /// step; none for a call of the app. A run limit keyed by the creating run
    /// counts it.
    pub creating_run: Option<uuid::Uuid>,
}

/// Why a build did not give an operation.
#[derive(Debug)]
pub enum BuildFailure {
    /// A failure that has no subject yet: the wire gives it the subject of the
    /// call (no target) and checks it against the refusal set of the call.
    Failed(Failure),
    /// A refusal that the build made with its own subject (the prepare step of
    /// a send).
    Refused(Refusal),
}

impl From<Failure> for BuildFailure {
    fn from(failure: Failure) -> Self {
        Self::Failed(failure)
    }
}

impl From<Refusal> for BuildFailure {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

/// The future of a build.
pub type BuildFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BuildFailure>> + Send + 'a>>;

/// A build that cannot fail and reads nothing: the operation is its request.
pub fn built<'a, T: Send + 'a>(value: T) -> BuildFuture<'a, T> {
    Box::pin(std::future::ready(Ok(value)))
}

/// An operation of the client that crosses the wire.
pub trait WireOperation: CoreOperation<Answer: WriteWire> {
    /// The wire name: the `op` member of the metadata.
    const NAME: &'static str;
    /// Who may run the operation.
    const REACHED_FROM: ReachedFrom;
    /// The members of `args`.
    type Request: ReadWire + WriteWire + Send;
    /// Whether the operation changes database state.
    const KIND: WireCallKind;

    /// The target that a refusal of the call names before the operation is
    /// built: the refusal of the lazy connect and of the guards. It reads the
    /// request only; a send names its task or workflow because the run id is
    /// minted by the build.
    fn target_of(request: &Self::Request) -> SubjectTarget;

    /// How long a call waits for the lazy connect: a wait with its own bound
    /// waits at most that long.
    fn connect_wait(_request: &Self::Request) -> ConnectWait {
        ConnectWait::ForConnectBound
    }

    /// Builds the operation from its request. It may read the registry and
    /// prepare the values; it writes nothing.
    ///
    /// Errors: the failure of the build (a refusal of the call, or a defect).
    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self>;

    /// Runs the operation as the attempt of `handle`, in this process. An
    /// operation that answers other refusals to an attempt than to the app
    /// (a command on a run: `COMMAND_ON_OWN_RUN`) runs as its attempt form.
    ///
    /// Errors: the refusal of the call. A defect panics with a
    /// [`HorsiesDefect`](crate::refusal::HorsiesDefect) payload.
    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_here(self))
    }
}

/// An operation of `attempt.app` that has a typed entry
/// ([`AttemptHandle::run_app`]): it waits for nothing
/// ([`WireOperation::run_in_attempt`] runs it), and its answer reads back from
/// the wire form that its writer gives. The one list of these operations is
/// `attempt_app_operations!`.
pub trait AttemptAppOperation:
    WireOperation<Answer: crate::operations::wire::read::ReadWire>
{
}

/// The future of an operation that runs as an attempt.
pub type AttemptRunFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Refusal>> + Send + 'a>>;

/// The future of a caller operation running inside a database step's transaction.
pub type StepCallerFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Refusal>> + Send + 'a>>;

/// An operation inside the caller's transaction that crosses the wire.
pub trait WireCallerOperation: CallerOperation<Answer: WriteWire> {
    /// The wire name: the `op` member of the metadata.
    const NAME: &'static str;
    /// The members of `args`.
    type Request: ReadWire + WriteWire + Send;

    /// The target that a refusal of the call names before the operation is
    /// built: the refusal of the lazy connect and of the guards. It reads the
    /// request only.
    fn target_of(request: &Self::Request) -> SubjectTarget;

    /// The database that the request names.
    fn caller_database(
        request: &Self::Request,
    ) -> &crate::operations::wire::families::caller::database::CallerDatabaseWire;

    /// Builds the operation from its request.
    ///
    /// Errors: the failure of the build (a refusal of the call, or a defect).
    fn build<'a>(request: Self::Request, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self>;

    /// Builds and runs this operation inside the database step's open
    /// transaction `tx`. Sealed: only the core implements this trait.
    fn run_in_database_step<'a, 'step, 'tx>(
        request: Self::Request,
        tx: &'a mut DatabaseStepTx<'step, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>
    where
        'step: 'a,
        'tx: 'a;
}

/// The result of one operation on the wire: the answer JSON and its value
/// area.
#[derive(Debug)]
pub struct WireAnswer {
    pub json: Value,
    pub values: Vec<u8>,
}
