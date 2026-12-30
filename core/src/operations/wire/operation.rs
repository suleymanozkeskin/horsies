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
use uuid::Uuid;

use crate::client_calls::attempt::AttemptHandle;
use crate::client_calls::checked_settings::CheckedSettings;
use crate::client_calls::connect_stage::ConnectWait;
use crate::operations::caller::step_call::StepCall;
use crate::operations::operation::EarlierCall;
use crate::operations::{CallOrigin, CallerOperation, CoreOperation};
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::frame_bounds::StoredValueLimitBytes;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect, Refusal,
    SubjectTarget,
};
use perennial_core_model::wire::read::ReadWire;
use perennial_core_model::wire::write::WriteWire;
use perennial_core_store::broker::connected::Connected;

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

/// The facts of an app that the builds of its calls read: a closed list.
///
/// The client of the app gives them from its checked inputs. A child that
/// runs a wake-up holds no client: its init frame gives it the facts of the
/// client that serves the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildFacts {
    /// The largest value that a call may store.
    pub stored_value_limit: StoredValueLimitBytes,
    /// Whether the creating calls run.
    pub sends_and_starts: SendsAndStarts,
    /// Where the run ids of the calls come from.
    pub ids: IdClock,
}

impl BuildFacts {
    /// The stored value limit as a length in memory, for the encoders.
    pub(crate) fn stored_value_limit_length(self) -> usize {
        match usize::try_from(self.stored_value_limit.get()) {
            Ok(bytes) => bytes,
            Err(_) => PerennialDefect {
                subject: DefectSubject::Component(CoreComponent::Dispatch),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::ConstantOutsideItsBound,
                },
            }
            .raise(),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl BuildFacts {
    /// The facts of a test app: the default stored value limit, the creating
    /// calls run, and the run ids come from the wall clock.
    pub(crate) fn of_test() -> Self {
        let limit = perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;
        Self {
            stored_value_limit: StoredValueLimitBytes::new(limit)
                .expect("the default stored value limit is inside its bound"),
            sends_and_starts: SendsAndStarts::Allowed,
            ids: IdClock::Wall,
        }
    }
}

/// Who makes the call that a build prepares.
#[derive(Clone, Copy)]
pub enum BuildCaller<'a> {
    /// The app, through the client of these settings. No run makes the
    /// call.
    App(&'a CheckedSettings),
    /// The body of an attempt: `origin` is the claim that it runs under.
    Attempt { origin: CallOrigin },
}

/// Where a build takes the options of the registry that a call leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefaultsFrom {
    /// A read of the registry for this call. The call writes what it read.
    TheRegistry,
    /// What the pool remembers, when it does. A registration can change it, so
    /// the operation compares it with the registry before it writes. When the
    /// registry gives other options, the operation writes nothing and the call
    /// builds it again with [`DefaultsFrom::TheRegistry`]: only a host that can
    /// build again asks for the memory of the pool.
    TheMemoryOfThePool,
}

/// What a build of an operation reads: the connection, the facts of the app
/// and who makes the call.
pub struct BuildContext<'a> {
    pub connected: &'a Connected,
    pub facts: BuildFacts,
    pub caller: BuildCaller<'a>,
    /// Where the build takes the options of the registry that the call leaves
    /// out. The makers of a context give [`DefaultsFrom::TheRegistry`]; only a
    /// host that can build its operation again asks for the memory of the pool
    /// ([`BuildContext::taking_defaults_from`]).
    pub(crate) defaults: DefaultsFrom,
}

impl<'a> BuildContext<'a> {
    /// This context for a build that takes the left-out options from `defaults`.
    pub(crate) fn taking_defaults_from(self, defaults: DefaultsFrom) -> Self {
        Self { defaults, ..self }
    }

    /// The run that makes the call: the task run of an attempt or an inline
    /// step; none for a call of the app. A run limit keyed by the creating run
    /// counts it.
    pub(crate) fn creating_run(&self) -> Option<Uuid> {
        match self.caller {
            BuildCaller::App(_) => None,
            BuildCaller::Attempt { origin } => origin.creating_run(),
        }
    }

    /// The checked settings of the client that makes the call.
    ///
    /// Only the builds that no attempt reaches read them: the operations of
    /// [`ReachedFrom::AppOnly`] and the [`WireCallerOperation`]s. The host of a
    /// call checks who may run it before the build, so a read of them in the
    /// call of an attempt is a defect.
    pub(crate) fn settings(&self) -> &'a CheckedSettings {
        match self.caller {
            BuildCaller::App(settings) => settings,
            BuildCaller::Attempt { .. } => PerennialDefect {
                subject: DefectSubject::Component(CoreComponent::Dispatch),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::ClientInputsReadInAttempt,
                },
            }
            .raise(),
        }
    }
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

/// An operation of the client that crosses the wire. Its answer reads back
/// from the wire form that its writer gives.
pub trait WireOperation: CoreOperation<Answer: WriteWire + ReadWire> {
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

    /// The earlier call that the request names
    /// ([`CoreOperation::earlier_call`]), before the operation is built: a
    /// connect that fails says nothing about it.
    fn earlier_call_of(_request: &Self::Request) -> EarlierCall {
        EarlierCall::NoneNamed
    }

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
    /// (a command on a run: `COMMAND_ON_OWN_RUN`) runs as its attempt form. An
    /// operation that writes commits nothing after the attempt lost its claim.
    ///
    /// Errors: the refusal of the call. A defect panics with a
    /// [`PerennialDefect`] payload.
    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match Self::KIND {
                WireCallKind::Write => handle.run_writing_call(self).await,
                WireCallKind::Read => handle.run_here(self).await,
            }
        })
    }
}

/// An operation of `attempt.app` that has a typed entry
/// ([`AttemptHandle::run_app`]): it waits for nothing
/// ([`WireOperation::run_in_attempt`] runs it). The one list of these
/// operations is `attempt_app_operations!`.
pub trait AttemptAppOperation: WireOperation {}

/// The future of an operation that runs as an attempt.
pub type AttemptRunFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Refusal>> + Send + 'a>>;

/// The future of a caller operation running inside a database step's transaction.
pub type StepCallerFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Refusal>> + Send + 'a>>;

/// An operation inside the caller's transaction that crosses the wire. Its
/// answer reads back from the wire form that its writer gives.
pub trait WireCallerOperation: CallerOperation<Answer: WriteWire + ReadWire> {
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
    /// transaction, as the call `step`. Sealed: only the core implements this trait.
    fn run_in_database_step<'a, 'tx>(
        request: Self::Request,
        step: StepCall<'a, 'tx>,
    ) -> StepCallerFuture<'a, Self::Answer>;
}

/// The result of one operation on the wire: the answer JSON and its value
/// area.
#[derive(Debug)]
pub struct WireAnswer {
    pub json: Value,
    pub values: Vec<u8>,
}
