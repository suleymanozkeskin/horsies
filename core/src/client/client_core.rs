//! The handle of one client: [`ClientCore`].
//!
//! It owns the process connection of the client and connects lazily, on the
//! first call, on a task of its own ([`crate::client::connect_stage`]). It
//! never installs the schema. Every call passes the guards, the check of
//! turned-off sends and starts, the lazy connect, and then the one
//! [`dispatch`](crate::operations::dispatch).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use crate::broker::client_family::ClientFamily;
use crate::broker::pools::CloseOutcome as PoolsCloseOutcome;
use crate::catalog::{DeployCode, TransientCode};
use crate::check::CheckedClient;
use crate::client::attempt::{AttemptApp, AttemptAppFacts};
use crate::client::config::CheckedWorker;
use crate::client::connect_stage::{
    connected_for, name_capacity_of, value_codec_of, ClientShared, ClientStage, ConnectWait,
    NotConnected, StageCell,
};
use crate::client::connected::{Connected, OwnPoolsClosed};
use crate::client::creating::{run_creation_of, RunCreation};
use crate::client::give_up::{CallGiveUp, RepairCounts, RepairCountsSnapshot};
use crate::client::guards::{check_call_guards, GuardFacts};
use crate::client::{CallForm, CloseOutcome, FaultSeam, IdClock, SendsAndStarts};
use crate::core::config::worker_profile::ProfileRequest;
use crate::core::history::rerun::CallerTransaction;
use crate::operations::caller::failure::lift_refusal;
use crate::operations::caller::rollback_only::end_failed_call;
use crate::operations::dispatch::refusal_of_failure;
use crate::operations::repair::{connect_within_bound, dispatch_within_bound, CallBound};
use crate::operations::wire::operation::{BuildCaller, BuildContext, BuildFacts};
use crate::operations::{
    dispatch_caller, CallCopy, CallMode, CallName, CallOrigin, CallerOperation, CoreOperation,
};
use crate::refusal::convert::connect::schema_stop_failure;
use crate::refusal::{
    BoundedText, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect,
    Refusal, RefusalDetail, RefusalKind, RefusalSubject,
};
use crate::worker::executor::child_host::{EventHandlerRefused, EventHandlerSet};
use crate::worker::executor::protocol::{StoredValueLimitBytes, MAX_EVENT_HANDLERS};
use crate::worker::served_app::{DefinitionsDigest, ServedApp};
use crate::worker_manifest::EventHandlers;

/// The subject of the call, after the guards, the check that the client of
/// `shared` is open and the check of turned-off sends and starts.
///
/// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
pub(crate) fn guarded_subject(
    shared: &ClientShared,
    call: CallName,
    target: crate::refusal::SubjectTarget,
    form: CallForm,
) -> Result<RefusalSubject, Refusal> {
    if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), form) {
        raise_defect(DefectSubject::Call(call), cause);
    }
    check_open(&shared.stage, call);
    admitted_subject(shared.checked.config().sends_and_starts(), call, target)
}

/// Checks that the client at `stage` is open. A call after its close raises
/// the defect `ClientUsedAfterClose`.
pub(crate) fn check_open(stage: &StageCell, call: CallName) {
    if stage.is_closed() {
        raise_defect(DefectSubject::Call(call), DefectCause::ClientUsedAfterClose);
    }
}

/// The subject of the call, after the check of turned-off sends and starts.
/// Pure.
///
/// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
pub(crate) fn admitted_subject(
    sends_and_starts: SendsAndStarts,
    call: CallName,
    target: crate::refusal::SubjectTarget,
) -> Result<RefusalSubject, Refusal> {
    let subject = RefusalSubject { call, target };
    match (sends_and_starts, run_creation_of(call)) {
        (SendsAndStarts::TurnedOff, RunCreation::CreatesRuns) => Err(Refusal::new(
            RefusalKind::Deploy(DeployCode::SendsAndStartsTurnedOff),
            subject,
            RefusalDetail::new("this client turned off sends and starts"),
        )),
        (SendsAndStarts::Allowed, _) | (SendsAndStarts::TurnedOff, RunCreation::CreatesNoRuns) => {
            Ok(subject)
        }
    }
}

/// The stored value limit that the definitions of `checked` declare. The check
/// refuses a limit outside the bound of its type, so such a limit here is a
/// defect.
fn stored_value_limit_of(checked: &CheckedClient) -> StoredValueLimitBytes {
    let bytes = checked.definitions().cluster_settings.stored_value_limit;
    match u64::try_from(bytes).map(StoredValueLimitBytes::new) {
        Ok(Some(limit)) => limit,
        Ok(None) | Err(_) => raise_defect(
            DefectSubject::Component(CoreComponent::ClientHandle),
            DefectCause::ContractBroken {
                what: ContractDefect::ConstantOutsideItsBound,
            },
        ),
    }
}

/// The notice handlers of a client with a worker.
pub(crate) enum NoticeRegistration {
    /// `serve` has not started: a registration adds a handler.
    Open(EventHandlerSet),
    /// `serve` started: the names of the handlers, for the manifest of each
    /// worker that this client serves. A later registration is a defect.
    Served(EventHandlers),
}

/// The core part of one client.
pub struct ClientCore {
    shared: Arc<ClientShared>,
    notices: Mutex<NoticeRegistration>,
    faults: FaultSeam,
    ids: IdClock,
    repairs: RepairCounts,
}

impl ClientCore {
    /// A client in the stage `NotConnected`, with no fault seam and run ids
    /// from the wall clock. Does no I/O and no check: the type of `checked`
    /// proves that the check ran. Cannot fail.
    pub fn create(checked: CheckedClient) -> ClientCore {
        ClientCore::create_with(checked, FaultSeam::Production, IdClock::Wall)
    }

    /// A client under the fault seam `faults` and the id clock `ids`: the
    /// form of a test runtime.
    pub(crate) fn create_with(
        checked: CheckedClient,
        faults: FaultSeam,
        ids: IdClock,
    ) -> ClientCore {
        crate::refusal::install_defect_panic_hook();
        if let crate::client::config::OtlpEndpoint::Endpoint(endpoint) =
            &checked.config().telemetry.otlp_trace
        {
            crate::telemetry::hierarchy::install_otlp_sink(endpoint.as_str().to_owned());
        }
        ClientCore {
            shared: Arc::new(ClientShared {
                checked,
                stage: Arc::new(StageCell::new()),
            }),
            notices: Mutex::new(NoticeRegistration::Open(EventHandlerSet::new())),
            faults,
            ids,
            repairs: RepairCounts::default(),
        }
    }

    /// How many retries, repairs and give-ups the calls of this client made
    /// since it was created.
    pub fn repair_counts(&self) -> RepairCountsSnapshot {
        self.repairs.snapshot()
    }

    /// The client family of this client.
    pub fn family(&self) -> ClientFamily {
        self.shared.checked.family()
    }

    /// The format of the log lines that the telemetry settings of this
    /// client name (`Telemetry.logs`).
    pub fn log_format(&self) -> crate::client::LogFormat {
        self.shared.checked.config().telemetry.logs
    }

    /// Whether `close` ran on this client.
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.stage.is_closed()
    }

    /// Where the run ids of this client come from.
    pub fn id_clock(&self) -> IdClock {
        self.ids
    }

    /// The fault seam of this client.
    pub(crate) fn faults(&self) -> &FaultSeam {
        &self.faults
    }

    /// The checked inputs of this client.
    pub(crate) fn checked(&self) -> &CheckedClient {
        &self.shared.checked
    }

    /// Runs `op` as a call of the app. Steps, in order: the guards; the
    /// refusal of a creating call on a client that turned off sends and
    /// starts; the lazy connect; the operation with the retry and the repair
    /// of `give_up_after` ([`dispatch_within_bound`]). A refusal is a value. A
    /// defect panics with a [`HorsiesDefect`] payload.
    pub async fn run<O: CoreOperation>(&self, op: O, form: CallForm) -> Result<O::Answer, Refusal> {
        self.run_waiting(
            op,
            form,
            ConnectWait::ForConnectBound,
            CallGiveUp::AppDefault,
        )
        .await
    }

    /// [`ClientCore::run`] for a call that names its own `give_up_after`.
    pub async fn run_within<O: CoreOperation>(
        &self,
        op: O,
        form: CallForm,
        give_up: CallGiveUp,
    ) -> Result<O::Answer, Refusal> {
        self.run_waiting(op, form, ConnectWait::ForConnectBound, give_up)
            .await
    }

    /// [`ClientCore::run`] for the copy `copy` of a call. A caller that gives
    /// the id of its call may send the call again after a lost answer: such a
    /// call runs as [`CallCopy::Repeat`], so an id whose record retention
    /// deleted answers `OutcomeUnknowable`, not that the clock of the client
    /// is behind.
    #[cfg(feature = "web")]
    pub(crate) async fn run_copy<O: CoreOperation>(
        &self,
        op: O,
        form: CallForm,
        copy: CallCopy,
    ) -> Result<O::Answer, Refusal> {
        self.run_copy_waiting(
            op,
            form,
            ConnectWait::ForConnectBound,
            CallGiveUp::AppDefault,
            copy,
        )
        .await
    }

    /// The bound of a call: the bound that the call names, or the
    /// `give_up_after` of the app; a call that waits for its connect as
    /// `wait` says keeps its own length when that is shorter.
    fn bound_of_call(&self, wait: ConnectWait, give_up: CallGiveUp) -> crate::client::GiveUpAfter {
        let base = give_up.bound_given(self.shared.checked.config().give_up_after());
        match wait {
            ConnectWait::ForConnectBound => base,
            ConnectWait::UpTo(length) => base.shortened_to(length),
        }
    }

    /// [`ClientCore::run`] for a call with a bound of its own: the call waits
    /// for a connect that runs at most as `wait` says, and gives up as
    /// `give_up` says.
    pub async fn run_waiting<O: CoreOperation>(
        &self,
        op: O,
        form: CallForm,
        wait: ConnectWait,
        give_up: CallGiveUp,
    ) -> Result<O::Answer, Refusal> {
        self.run_copy_waiting(op, form, wait, give_up, CallCopy::First)
            .await
    }

    /// [`ClientCore::run_waiting`] for the copy `copy` of a call.
    async fn run_copy_waiting<O: CoreOperation>(
        &self,
        op: O,
        form: CallForm,
        wait: ConnectWait,
        give_up: CallGiveUp,
        copy: CallCopy,
    ) -> Result<O::Answer, Refusal> {
        let subject = match self.guarded_subject(O::CALL, op.target(), form) {
            Ok(subject) => subject,
            Err(refusal) => {
                self.faults.end_of_call(O::CALL);
                return Err(refusal);
            }
        };
        if let Some(answer) = self.answer_on_never_installed::<O>(wait).await {
            self.faults.end_of_call(O::CALL);
            return Ok(answer);
        }
        let within = CallBound {
            bound: self.bound_of_call(wait, give_up),
            started: tokio::time::Instant::now(),
            counts: &self.repairs,
        };
        let result = match connect_within_bound(
            || self.connected(O::CALL, &subject, O::REFUSALS, wait),
            &subject,
            &within,
        )
        .await
        {
            Ok(connected) => {
                dispatch_within_bound(
                    &connected,
                    op,
                    CallMode {
                        origin: CallOrigin::App,
                        copy,
                    },
                    &self.faults,
                    &within,
                )
                .await
            }
            Err(refusal) => Err(refusal),
        };
        self.faults.end_of_call(O::CALL);
        result
    }

    /// The answer of a call that needs no schema, when the database was never
    /// installed: `Some` only for an operation that states one
    /// ([`CoreOperation::ANSWER_ON_NEVER_INSTALLED`]) and a connect that met
    /// no schema `horsies`. Every other state of the connect is for the call
    /// itself to meet. The check connects as the call does and keeps no
    /// state.
    async fn answer_on_never_installed<O: CoreOperation>(
        &self,
        wait: ConnectWait,
    ) -> Option<O::Answer> {
        let answer = O::ANSWER_ON_NEVER_INSTALLED?;
        match connected_for(&self.shared, O::CALL, wait).await {
            Err(NotConnected::NeverInstalled(_)) => Some(answer()),
            Ok(_)
            | Err(
                NotConnected::AttemptFailed(_)
                | NotConnected::BoundPassed
                | NotConnected::Closed
                | NotConnected::AttemptLost
                | NotConnected::SchemaStopped(_),
            ) => None,
        }
    }

    /// Runs `op` in the transaction of the caller, with the steps of
    /// [`ClientCore::run`], and no retry and no repair: the commit of the
    /// caller decides. A transient failure of the lazy connect is a refusal
    /// that the caller's transaction did not meet.
    ///
    /// A refusal leaves the transaction able only to roll back
    /// ([`crate::operations::caller::rollback_only`]). The call commits and
    /// rolls back nothing itself.
    pub async fn run_caller<O: CallerOperation, T: CallerTransaction>(
        &self,
        op: O,
        caller: &mut T,
        form: CallForm,
    ) -> Result<O::Answer, Refusal> {
        let result = self.run_caller_leaving_transaction(op, caller, form).await;
        self.close_failed_call(&result, caller).await;
        result
    }

    /// Builds the caller-transaction operation `O` from `request` and runs it
    /// on `caller`: [`ClientCore::build_caller`] then
    /// [`ClientCore::run_caller`], with one end for both. A refusal of either
    /// step leaves the transaction able only to roll back.
    ///
    /// Errors: the refusals of the two steps. A defect panics with a
    /// [`HorsiesDefect`] payload.
    pub async fn run_caller_request<
        O: crate::operations::wire::operation::WireCallerOperation,
        T: CallerTransaction,
    >(
        &self,
        request: O::Request,
        caller: &mut T,
        form: CallForm,
    ) -> Result<O::Answer, Refusal> {
        let result = match self
            .build_caller::<O>(request, form)
            .await
            .map_err(lift_refusal)
        {
            Ok(operation) => {
                self.run_caller_leaving_transaction(operation, caller, form)
                    .await
            }
            Err(refusal) => Err(refusal),
        };
        self.close_failed_call(&result, caller).await;
        result
    }

    /// Makes the caller's transaction able only to roll back when `result` is
    /// a refusal; does nothing for an answer.
    pub(crate) async fn close_failed_call<A, T: CallerTransaction>(
        &self,
        result: &Result<A, Refusal>,
        caller: &mut T,
    ) {
        match result {
            Ok(_answer) => {}
            Err(refusal) => {
                let _confirmed = end_failed_call(caller, &refusal.subject).await;
            }
        }
    }

    /// Makes the transaction `caller` able only to roll back, because the
    /// client refused `call` itself: an argument of the call has no wire form,
    /// so the call never reached the core. A refusal of the core does the same
    /// ([`ClientCore::run_caller`]). The refusal of the client stays the
    /// answer of the call. It commits and rolls back nothing.
    ///
    /// A transaction that is not confirmed as able only to roll back is the
    /// defect `CallerTransactionNotAborted`.
    pub async fn end_call_refused_by_client<T: CallerTransaction>(
        &self,
        call: CallName,
        caller: &mut T,
    ) {
        let subject = RefusalSubject {
            call,
            target: crate::refusal::SubjectTarget::NoTarget,
        };
        let _confirmed = end_failed_call(caller, &subject).await;
    }

    /// [`ClientCore::run_caller`] without the end of a failed call: the
    /// transaction stays as the call left it.
    pub(crate) async fn run_caller_leaving_transaction<O: CallerOperation, T: CallerTransaction>(
        &self,
        op: O,
        caller: &mut T,
        form: CallForm,
    ) -> Result<O::Answer, Refusal> {
        let subject = self.guarded_subject(O::CALL, op.target(), form)?;
        let connected = if op.is_outbox_call() {
            Arc::new(self.detached_connected())
        } else {
            self.connected(O::CALL, &subject, O::REFUSALS, ConnectWait::ForConnectBound)
                .await
                .map_err(lift_refusal)?
        };
        dispatch_caller(&connected, op, caller, &self.faults).await
    }

    /// The connected client for a call that the wire builds from its
    /// metadata: the guards, the check of turned-off sends and starts and the
    /// lazy connect of [`ClientCore::run`], with no operation yet (so the
    /// subject names the `target` that the request gives).
    ///
    /// Errors: the refusals of those steps for the subject of `call` and
    /// `target`.
    pub(crate) async fn connected_for_wire(
        &self,
        call: CallName,
        target: crate::refusal::SubjectTarget,
        allowed: &[crate::refusal::RefusalCode],
        form: CallForm,
        wait: ConnectWait,
    ) -> Result<Arc<crate::client::Connected>, Refusal> {
        let subject = self.guarded_subject(call, target, form)?;
        self.connected(call, &subject, allowed, wait).await
    }

    /// The facts of this client that the builds of its calls read.
    fn build_facts(&self) -> BuildFacts {
        BuildFacts {
            stored_value_limit: stored_value_limit_of(&self.shared.checked),
            sends_and_starts: self.shared.checked.config().sends_and_starts(),
            ids: self.ids,
        }
    }

    /// What the build of a call reads that the app makes on `connected`.
    pub(crate) fn build_context<'a>(&'a self, connected: &'a Connected) -> BuildContext<'a> {
        BuildContext {
            connected,
            facts: self.build_facts(),
            caller: BuildCaller::App(&self.shared.checked),
        }
    }

    /// The subject of the call, after the guards and the check of turned-off
    /// sends and starts.
    ///
    /// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
    pub(crate) fn guarded_subject(
        &self,
        call: CallName,
        target: crate::refusal::SubjectTarget,
        form: CallForm,
    ) -> Result<RefusalSubject, Refusal> {
        guarded_subject(&self.shared, call, target, form)
    }

    /// A connected value with the app codec and no horsies connection: an
    /// outbox call uses the caller's connection only.
    pub(crate) fn detached_connected(&self) -> Connected {
        let codec = value_codec_of(&self.shared.checked.config().codec);
        let capacity = name_capacity_of(self.shared.checked.definitions());
        Connected::detached(codec, capacity)
    }

    /// The facts of this client that the attempts of its worker read for
    /// `attempt.app`.
    pub(crate) fn attempt_app_facts(&self) -> AttemptAppFacts {
        AttemptAppFacts::of_client(self.build_facts(), Arc::clone(&self.shared.stage))
    }

    /// The `attempt.app` of the attempts of the worker of this client.
    pub(crate) fn attempt_app(&self) -> AttemptApp {
        AttemptApp::OfClient(self.attempt_app_facts())
    }

    /// The app that this client serves: the name of its worker and the digest
    /// of its definitions. The worker process and each of its children read it
    /// here, so the two compare the same facts.
    pub fn served_app(&self) -> ServedApp {
        let checked = self.checked();
        match checked.config().worker() {
            CheckedWorker::NoWorker => ServedApp::NoWorkerOfClient,
            CheckedWorker::Worker(manifest) => match &manifest.profile {
                ProfileRequest::Named { name } => ServedApp::Worker {
                    worker_name: name.clone(),
                    definitions: DefinitionsDigest::of(checked.definitions()),
                },
                ProfileRequest::NotGiven => ServedApp::NoWorkerOfClient,
            },
        }
    }

    /// The connected client for the call `call`.
    ///
    /// Errors: the refusal of the connect for the subject `subject`, when the
    /// call may answer it (`allowed`), or when the bound of the call passed.
    /// A connect that `close` ended is a defect.
    async fn connected(
        &self,
        call: CallName,
        subject: &RefusalSubject,
        allowed: &[crate::refusal::RefusalCode],
        wait: ConnectWait,
    ) -> Result<Arc<crate::client::Connected>, Refusal> {
        match connected_for(&self.shared, call, wait).await {
            Ok(connected) => Ok(connected),
            Err(NotConnected::AttemptFailed(failure) | NotConnected::NeverInstalled(failure)) => {
                Err(refusal_of_failure(failure, subject.clone(), allowed))
            }
            Err(NotConnected::SchemaStopped(stop)) => Err(refusal_of_failure(
                schema_stop_failure(&stop),
                subject.clone(),
                allowed,
            )),
            Err(NotConnected::BoundPassed) => Err(refusal_of_failure(
                Failure::refused(
                    RefusalKind::Transient(TransientCode::DatabasePoolWaitTimedOut),
                    "the call's own bound passed while the client connected",
                ),
                subject.clone(),
                allowed,
            )),
            Err(NotConnected::Closed) => raise_defect(
                DefectSubject::Call(call),
                DefectCause::ClientClosedDuringCall,
            ),
            Err(NotConnected::AttemptLost) => raise_defect(
                DefectSubject::Component(CoreComponent::ClientHandle),
                DefectCause::CorePanicked {
                    message: BoundedText::new(
                        "the connect task of the client ended with no result",
                    ),
                },
            ),
        }
    }

    /// Registers an event handler for the notices of the worker: `register`
    /// adds it to the set of this client.
    ///
    /// Errors: [`EventHandlerRefused`]; nothing is registered.
    ///
    /// A client with no worker, or a client whose `serve` started, is a
    /// defect ([`DefectCause::NoticeHandlerWithoutWorker`],
    /// [`DefectCause::NoticeHandlerAfterServeStarted`]). A client that holds
    /// [`MAX_EVENT_HANDLERS`] handlers already is a defect too
    /// ([`DefectCause::NoticeHandlerLimitReached`]): the most that an app
    /// takes is a setup bound, not a refusal of a call.
    pub fn register_notice_handler(
        &self,
        register: impl FnOnce(&mut EventHandlerSet) -> Result<(), EventHandlerRefused>,
    ) -> Result<(), EventHandlerRefused> {
        let subject = DefectSubject::Component(CoreComponent::ClientHandle);
        let mut notices = self.notices.lock().unwrap_or_else(PoisonError::into_inner);
        match (&mut *notices, self.shared.checked.config().worker()) {
            (_, CheckedWorker::NoWorker) => {
                raise_defect(subject, DefectCause::NoticeHandlerWithoutWorker)
            }
            (NoticeRegistration::Served(_), CheckedWorker::Worker(_)) => {
                raise_defect(subject, DefectCause::NoticeHandlerAfterServeStarted)
            }
            (NoticeRegistration::Open(set), CheckedWorker::Worker(_))
                if set.len() >= MAX_EVENT_HANDLERS =>
            {
                raise_defect(subject, DefectCause::NoticeHandlerLimitReached)
            }
            (NoticeRegistration::Open(set), CheckedWorker::Worker(_)) => register(set),
        }
    }

    /// The notice handlers for the manifest of a worker that `serve` starts.
    /// The first call ends the registration (`Open` becomes `Served`). Each
    /// later call answers the same handlers: a worker that is served again,
    /// for example after a transient refusal, delivers the same notices.
    pub(crate) fn handlers_of_served_worker(&self) -> EventHandlers {
        let mut notices = self.notices.lock().unwrap_or_else(PoisonError::into_inner);
        let handlers = match &*notices {
            NoticeRegistration::Open(set) => set.manifest(),
            NoticeRegistration::Served(handlers) => handlers.clone(),
        };
        *notices = NoticeRegistration::Served(handlers.clone());
        handlers
    }

    /// Closes the client. Steps, in order: the stage becomes `Closed`, so a
    /// later call is a defect; a connect that runs is stopped, and what it
    /// built is closed; a connected client cancels the waits in flight, ends
    /// its writes (bound `CLOSE_WRITE_BOUND`), drains the owed notices
    /// (bound `CLOSE_NOTICE_DRAIN_BOUND`) and closes its pools.
    pub async fn close(&self) -> CloseOutcome {
        let outcome = match self.shared.stage.take_for_close() {
            ClientStage::NotConnected => CloseOutcome::NeverConnected,
            ClientStage::Closed => CloseOutcome::AlreadyClosed,
            ClientStage::Connecting(attempt) => match attempt.end_by_close().await {
                crate::client::connect_stage::AttemptEnd::NothingLeftOpen => {
                    CloseOutcome::NeverConnected
                }
                crate::client::connect_stage::AttemptEnd::ClosedByClose(pools) => {
                    CloseOutcome::Closed { pools }
                }
            },
            ClientStage::Connected(connected) => {
                connected.calls().cancel();
                let pools = match connected.close_own_pools().await {
                    OwnPoolsClosed::Closed(outcome) => outcome,
                    OwnPoolsClosed::NoneOwned => PoolsCloseOutcome::AlreadyIdle,
                };
                CloseOutcome::Closed { pools }
            }
        };
        crate::telemetry::hierarchy::flush();
        outcome
    }
}

/// Raises the defect `cause` at `subject`.
pub(crate) fn raise_defect(subject: DefectSubject, cause: DefectCause) -> ! {
    HorsiesDefect { subject, cause }.raise()
}

#[cfg(test)]
pub(crate) mod tests;
