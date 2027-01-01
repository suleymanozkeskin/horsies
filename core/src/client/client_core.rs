//! The handle of one client: [`ClientCore`].
//!
//! It owns the process connection of the client and connects lazily, on the
//! first call, on a task of its own ([`perennial_core_operations::client_calls::connect_stage`]). It
//! never installs the schema. Every call passes the guards, the check of
//! turned-off sends and starts, the lazy connect, and then the one
//! [`dispatch`](perennial_core_operations::operations::dispatch).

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
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::check::{
    format_lost_worker_line, CheckProblem, CheckedApp, CheckedClient, LostWorkerLine,
};
use crate::client::{CallForm, CloseOutcome, FaultSeam, IdClock};
use crate::live_check::findings::oldest_transaction::{
    oldest_transaction_line, read_oldest_transaction, OldestTransaction,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::served_app::{ServedApp, ServedDefinitions};
use perennial_core_model::core::worker_liveness::LostWorkerTimes;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{
    CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal, RefusalSubject,
};
use perennial_core_model::worker_manifest::EventHandlers;
use perennial_core_operations::client_calls::attempt::{AttemptApp, AttemptAppFacts};
use perennial_core_operations::client_calls::calls::app_call::{BuiltOperation, CallTerms};
use perennial_core_operations::client_calls::calls::ClientCalls;
use perennial_core_operations::client_calls::checked_settings::CheckedSettings;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::client_calls::connect_stage::{
    output_or_panic, ClientShared, ClientStage, ConnectWait,
};
use perennial_core_operations::client_calls::give_up::{CallGiveUp, RepairCountsSnapshot};
use perennial_core_operations::client_calls::guarded_call::raise_defect;
use perennial_core_operations::operations::caller::failure::lift_refusal;
use perennial_core_operations::operations::commands::refusal_sets::SERVICE_CODES;
use perennial_core_operations::operations::{CallCopy, CallName, CallerOperation, CoreOperation};
use perennial_core_store::broker::caller_transaction::rollback_only::end_failed_call;
use perennial_core_store::broker::connected::OwnPoolsClosed;
use perennial_core_store::history::rerun::CallerTransaction;
use perennial_core_worker::worker::executor::child_host::{EventHandlerRefused, EventHandlerSet};
use perennial_core_worker::worker::executor::protocol::MAX_EVENT_HANDLERS;

/// The notice handlers of a client with a worker.
pub(crate) enum NoticeRegistration {
    /// `serve` has not started: a registration adds a handler.
    Open(EventHandlerSet),
    /// `serve` started: the names of the handlers, for the manifest of each
    /// worker that this client serves. A later registration is a defect.
    Served(EventHandlers),
}

/// The work of a close.
type CloseWork = Pin<Box<dyn Future<Output = CloseOutcome> + Send>>;

/// The one close of a client, which every caller of [`ClientCore::close`]
/// shares.
#[derive(Default)]
struct SharedClose {
    /// The work after its start and before its end. The caller that has the
    /// lock drives it. When that caller goes away, the work stays here and the
    /// next caller goes on with it.
    work: tokio::sync::Mutex<Option<CloseWork>>,
    /// What the close found, after its end.
    found: OnceLock<CloseOutcome>,
}

impl SharedClose {
    /// The outcome of the close of the client `shared`: of the work that this
    /// call starts, or of the work that runs already. `AlreadyClosed` when the
    /// close ended before this call.
    ///
    /// A panic of the work goes on to the caller that drives it. The work is
    /// over then, and a later close starts the work of a closed client.
    async fn outcome(&self, shared: &Arc<ClientShared>) -> CloseOutcome {
        self.outcome_of(|| Box::pin(close_connection_and_pools(Arc::clone(shared))))
            .await
    }

    /// [`SharedClose::outcome`] with the work that `start` makes.
    async fn outcome_of(&self, start: impl FnOnce() -> CloseWork) -> CloseOutcome {
        if self.found.get().is_some() {
            return CloseOutcome::AlreadyClosed;
        }
        let mut work = self.work.lock().await;
        if let Some(found) = self.found.get() {
            return *found;
        }
        let ended = output_or_panic(work.get_or_insert_with(start).as_mut()).await;
        *work = None;
        match ended {
            Ok(outcome) => *self.found.get_or_init(|| outcome),
            Err(panicked) => std::panic::resume_unwind(panicked),
        }
    }
}

/// Makes the transaction `caller` able only to roll back after the call
/// `call` failed in it, with no subject target: the call ended before its
/// target was known, or it ended with a defect.
///
/// A transaction that is not confirmed as able only to roll back is the
/// defect `CallerTransactionNotAborted`.
async fn leave_rollback_only<T: CallerTransaction>(call: CallName, caller: &mut T) {
    let subject = RefusalSubject {
        call,
        target: perennial_core_model::refusal::SubjectTarget::NoTarget,
    };
    let _confirmed = end_failed_call(caller, &subject).await;
}

/// The core part of one client.
pub struct ClientCore {
    /// What the calls of the client run on.
    calls: ClientCalls,
    /// The code of the app and its declaration.
    app: CheckedApp,
    notices: Mutex<NoticeRegistration>,
    close: SharedClose,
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
        perennial_core_model::refusal::install_defect_panic_hook();
        if let perennial_core_operations::client_calls::config::OtlpEndpoint::Endpoint(endpoint) =
            &checked.config().telemetry.otlp_trace
        {
            perennial_core_telemetry::telemetry::hierarchy::install_otlp_sink(
                endpoint.as_str().to_owned(),
            );
        }
        let (settings, app) = checked.into_parts();
        ClientCore {
            calls: ClientCalls::new(settings, faults, ids),
            app,
            notices: Mutex::new(NoticeRegistration::Open(EventHandlerSet::new())),
            close: SharedClose::default(),
        }
    }

    /// How many retries, repairs and give-ups the calls of this client made
    /// since it was created.
    pub fn repair_counts(&self) -> RepairCountsSnapshot {
        self.calls.repairs.snapshot()
    }

    /// The client family of this client.
    pub fn family(&self) -> ClientFamily {
        self.settings().family()
    }

    /// The format of the log lines that the telemetry settings of this
    /// client name (`Telemetry.logs`).
    pub fn log_format(&self) -> crate::client::LogFormat {
        self.settings().config().telemetry.logs
    }

    /// What `check` prints about a lost worker of this client. Does no I/O.
    pub fn lost_worker_line(&self) -> LostWorkerLine {
        match &self.settings().config().worker {
            CheckedWorker::NoWorker => LostWorkerLine::NoWorker,
            CheckedWorker::Worker(manifest) => {
                let recovery = manifest.recovery.to_config();
                match LostWorkerTimes::from_recovery_config(&recovery) {
                    Ok(times) => LostWorkerLine::Line(format_lost_worker_line(&times)),
                    Err(refused) => {
                        panic!("the check of the client passed these liveness times: {refused}")
                    }
                }
            }
        }
    }

    /// What `check --live` prints about the oldest open transaction of the server of
    /// this client, for its output only: a failed read gives a line with its cause, and
    /// changes nothing in the result of the check.
    pub fn oldest_transaction_line(&self, form: CallForm) -> EntryFuture<'_, String> {
        Box::pin(async move { oldest_transaction_line(&self.oldest_transaction(form).await) })
    }

    /// Reads the oldest open transaction of the server. Errors: the text of the cause.
    async fn oldest_transaction(&self, form: CallForm) -> Result<OldestTransaction, String> {
        let connected = self
            .calls
            .connected_for_wire(
                CallName::CheckLive,
                perennial_core_model::refusal::SubjectTarget::NoTarget,
                SERVICE_CODES,
                form,
                ConnectWait::ForConnectBound,
            )
            .await
            .map_err(|refusal| refusal.detail.as_str().to_owned())?;
        let pools = connected.open_pools().map_err(|cause| cause.to_string())?;
        read_oldest_transaction(pools.main(), connected.statement_log())
            .await
            .map_err(|cause| cause.to_string())
    }

    /// The findings of the check of the config of this client, which `check`
    /// lists beside the findings of its definitions. Does no I/O.
    pub fn config_findings(&self) -> &[CheckProblem] {
        &self.app.config_findings
    }

    /// Whether `close` ran on this client.
    pub(crate) fn is_closed(&self) -> bool {
        self.calls.shared.stage.is_closed()
    }

    /// Where the run ids of this client come from.
    pub fn id_clock(&self) -> IdClock {
        self.calls.ids
    }

    /// What the calls of this client run on.
    pub(crate) fn calls(&self) -> &ClientCalls {
        &self.calls
    }

    /// The checked settings of this client.
    pub(crate) fn settings(&self) -> &CheckedSettings {
        self.calls.settings()
    }

    /// The code of the app and its declaration, after the check.
    pub(crate) fn app(&self) -> &CheckedApp {
        &self.app
    }

    /// The connected client, after its first call connected it.
    #[cfg(test)]
    pub(crate) fn connected_in_test(&self) -> Arc<crate::client::Connected> {
        self.calls.connected_in_test()
    }

    /// Runs `op` as a call of the app. Steps, in order: the guards; the
    /// refusal of a creating call on a client that turned off sends and
    /// starts; the lazy connect; the operation with the retry and the repair
    /// of `give_up_after`. A refusal is a value. A defect panics with a
    /// [`PerennialDefect`] payload.
    pub async fn run<O: CoreOperation>(&self, op: O, form: CallForm) -> Result<O::Answer, Refusal> {
        self.run_waiting(
            op,
            form,
            ConnectWait::ForConnectBound,
            CallGiveUp::AppDefault,
        )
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
        let terms = CallTerms {
            form,
            wait: ConnectWait::ForConnectBound,
            give_up: CallGiveUp::AppDefault,
            copy,
        };
        self.calls.run_call(BuiltOperation::new(op), terms).await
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
        let terms = CallTerms {
            form,
            wait,
            give_up,
            copy: CallCopy::First,
        };
        self.calls.run_call(BuiltOperation::new(op), terms).await
    }

    /// Runs `op` in the transaction of the caller, with the steps of
    /// [`ClientCore::run`], and no retry and no repair: the commit of the
    /// caller decides. A transient failure of the lazy connect is a refusal
    /// that the caller's transaction did not meet.
    ///
    /// A refusal and a defect leave the transaction able only to roll back
    /// ([`perennial_core_store::broker::caller_transaction::rollback_only`], and
    /// [`ClientCore::end_caller_call`]). The call commits and rolls back nothing itself.
    pub async fn run_caller<O: CallerOperation, T: CallerTransaction>(
        &self,
        op: O,
        caller: &mut T,
        form: CallForm,
    ) -> Result<O::Answer, Refusal> {
        let ended =
            output_or_panic(self.calls.run_caller_leaving_transaction(op, caller, form)).await;
        self.end_caller_call(O::CALL, ended, caller).await
    }

    /// Builds the caller-transaction operation `O` from `request` and runs it
    /// on `caller`: [`ClientCore::build_caller`] then
    /// [`ClientCore::run_caller`], with one end for both. A refusal of either
    /// step leaves the transaction able only to roll back.
    ///
    /// Errors: the refusals of the two steps. A defect panics with a
    /// [`PerennialDefect`] payload.
    pub async fn run_caller_request<
        O: perennial_core_operations::operations::wire::operation::WireCallerOperation,
        T: CallerTransaction,
    >(
        &self,
        request: O::Request,
        caller: &mut T,
        form: CallForm,
    ) -> Result<O::Answer, Refusal> {
        let ended = output_or_panic(async {
            match self
                .build_caller::<O>(request, form)
                .await
                .map_err(lift_refusal)
            {
                Ok(operation) => {
                    self.calls
                        .run_caller_leaving_transaction(operation, &mut *caller, form)
                        .await
                }
                Err(refusal) => Err(refusal),
            }
        })
        .await;
        self.end_caller_call(O::CALL, ended, caller).await
    }

    /// The end of the call `call` in the transaction `caller`, from what its
    /// run `ended` with: an answer, a refusal, or the payload of a defect
    /// panic. A refusal and a defect both leave the transaction able only to
    /// roll back, because the core can have written a part of the call before
    /// it; the defect then goes on with its payload. An answer changes
    /// nothing.
    ///
    /// Errors: the refusal of the call. A defect panics again, after the
    /// transaction can only roll back; a transaction that is not confirmed as
    /// able only to roll back is the defect `CallerTransactionNotAborted` in
    /// its place.
    pub(crate) async fn end_caller_call<A, T: CallerTransaction>(
        &self,
        call: CallName,
        ended: Result<Result<A, Refusal>, Box<dyn std::any::Any + Send>>,
        caller: &mut T,
    ) -> Result<A, Refusal> {
        match ended {
            Ok(result) => {
                self.close_failed_call(&result, caller).await;
                result
            }
            Err(defect) => {
                leave_rollback_only(call, caller).await;
                // `resume_unwind` runs no panic hook: the hook ran at the panic.
                std::panic::resume_unwind(defect)
            }
        }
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
        leave_rollback_only(call, caller).await;
    }

    /// The facts of this client that the attempts of its test runtime read for
    /// `attempt.app`.
    pub(crate) fn attempt_app_facts(&self) -> AttemptAppFacts {
        AttemptAppFacts::of_test_client(
            self.calls.build_facts(),
            Arc::clone(&self.calls.shared.stage),
        )
    }

    /// The `attempt.app` of the attempts of the worker of this client. A close
    /// of this client while the worker drains does not end it.
    pub(crate) fn attempt_app(&self) -> AttemptApp {
        AttemptApp::OfClient(AttemptAppFacts::of_worker(self.calls.build_facts()))
    }

    /// The app that this client serves: its definitions. The worker process
    /// and each of its children read it here, so the two compare the same
    /// facts.
    pub fn served_app(&self) -> ServedApp {
        ServedApp::OfClient(Arc::new(ServedDefinitions::of(
            self.settings().definitions(),
        )))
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
        match (&mut *notices, self.settings().config().worker()) {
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
    /// built is closed; a connected client cancels the waits in flight, waits
    /// for the calls in flight that write (bound `CLOSE_WRITE_BOUND`), drains
    /// the owed notices (bound `CLOSE_NOTICE_DRAIN_BOUND`) and closes its
    /// pools. A call that is still in flight then gets the defect
    /// `CLIENT_USED_AFTER_CLOSE` at its next checkout of a connection.
    ///
    /// A close that comes while another one runs waits for the end of that one
    /// and gives the same outcome. A close after the end gives
    /// [`CloseOutcome::AlreadyClosed`]. A caller that drops its close stops
    /// nothing for the others: the next close goes on with the same work. With
    /// no other caller the work rests, and the drop of the client closes the
    /// connections with no wait for the writes.
    pub fn close(&self) -> EntryFuture<'_, CloseOutcome> {
        Box::pin(self.close.outcome(&self.calls.shared))
    }
}

/// The body of [`ClientCore::close`].
async fn close_connection_and_pools(shared: Arc<ClientShared>) -> CloseOutcome {
    let outcome = match shared.stage.take_for_close() {
        ClientStage::NotConnected => CloseOutcome::NeverConnected,
        ClientStage::Closed => CloseOutcome::AlreadyClosed,
        ClientStage::Connecting(attempt) => match attempt.end_by_close().await {
            perennial_core_operations::client_calls::connect_stage::AttemptEnd::NothingLeftOpen => {
                CloseOutcome::NeverConnected
            }
            perennial_core_operations::client_calls::connect_stage::AttemptEnd::ClosedByClose(
                pools,
            ) => CloseOutcome::from(pools),
        },
        ClientStage::Connected(connected) => {
            connected.calls().cancel();
            match connected.close_own_pools().await {
                OwnPoolsClosed::Closed(pools) => CloseOutcome::from(pools),
                OwnPoolsClosed::NoneOwned => CloseOutcome::Closed,
            }
        }
    };
    if let CloseOutcome::ClosedWithWritesUnfinished { unfinished } = outcome {
        tracing::warn!(
            unfinished,
            "the app closed its connections while calls that write still ran; their outcome is \
             unknown"
        );
    }
    perennial_core_telemetry::telemetry::hierarchy::flush();
    outcome
}

#[cfg(test)]
pub(crate) mod tests;
