//! What a call of a client runs on: [`ClientCalls`]. It holds the settings and the
//! connection of the client, and no code of the app. The handle that an app holds is
//! [`ClientCore`](crate::client::ClientCore).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod app_call;

use std::sync::Arc;

use crate::catalog::TransientCode;
use crate::client::checked_settings::CheckedSettings;
use crate::client::connect_stage::{
    connected_for, name_capacity_of, value_codec_of, ClientShared, ConnectWait, NotConnected,
    StageCell,
};
use crate::client::connected::{Connected, SchemaCheckRefused};
use crate::client::give_up::RepairCounts;
use crate::client::guarded_call::{admitted_subject, check_open, raise_defect};
use crate::client::guards::{check_call_guards, GuardFacts};
use crate::client::{CallForm, FaultSeam, IdClock};
use crate::core::history::rerun::CallerTransaction;
use crate::operations::caller::failure::lift_refusal;
use crate::operations::dispatch::refusal_of_failure;
use crate::operations::wire::operation::{BuildCaller, BuildContext, BuildFacts, DefaultsFrom};
use crate::operations::{dispatch_caller, CallName, CallerOperation};
use crate::refusal::convert::connect::schema_stop_failure;
use crate::refusal::{
    BoundedText, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, Refusal,
    RefusalKind, RefusalSubject,
};
use crate::worker::executor::protocol::StoredValueLimitBytes;

/// The stored value limit that the definitions of `settings` declare. The check
/// refuses a limit outside the bound of its type, so such a limit here is a
/// defect.
fn stored_value_limit_of(settings: &CheckedSettings) -> StoredValueLimitBytes {
    let bytes = settings.definitions().cluster_settings.stored_value_limit;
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

/// The part of a client that its calls run on.
pub struct ClientCalls {
    pub(crate) shared: Arc<ClientShared>,
    pub(crate) faults: FaultSeam,
    pub(crate) ids: IdClock,
    pub(crate) repairs: RepairCounts,
}

impl ClientCalls {
    /// The calls of a client of `settings` in the stage `NotConnected`, under the
    /// fault seam `faults` and the id clock `ids`. Does no I/O.
    pub(crate) fn new(settings: CheckedSettings, faults: FaultSeam, ids: IdClock) -> Self {
        Self {
            shared: Arc::new(ClientShared {
                settings,
                stage: Arc::new(StageCell::new()),
            }),
            faults,
            ids,
            repairs: RepairCounts::default(),
        }
    }

    /// The checked settings of the client.
    pub(crate) fn settings(&self) -> &CheckedSettings {
        &self.shared.settings
    }

    /// [`ClientCore::run_caller`](crate::client::ClientCore::run_caller) without the
    /// end of a failed call: the transaction stays as the call left it.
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
    /// lazy connect of [`ClientCore::run`](crate::client::ClientCore::run), with no
    /// operation yet (so the subject names the `target` that the request gives).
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

    /// The connected client, after its first call connected it.
    #[cfg(test)]
    pub(crate) fn connected_in_test(&self) -> Arc<crate::client::Connected> {
        use crate::client::connect_stage::ClientStage;
        match &*self.shared.stage.lock() {
            ClientStage::Connected(connected) => Arc::clone(connected),
            ClientStage::NotConnected | ClientStage::Connecting(_) | ClientStage::Closed => {
                panic!("the client is connected after its first call")
            }
        }
    }

    /// The facts of this client that the builds of its calls read.
    pub(crate) fn build_facts(&self) -> BuildFacts {
        BuildFacts {
            stored_value_limit: stored_value_limit_of(self.settings()),
            sends_and_starts: self.settings().config().sends_and_starts(),
            ids: self.ids,
        }
    }

    /// What the build of a call reads that the app makes on `connected`.
    pub(crate) fn build_context<'a>(&'a self, connected: &'a Connected) -> BuildContext<'a> {
        BuildContext {
            connected,
            facts: self.build_facts(),
            caller: BuildCaller::App(self.settings()),
            defaults: DefaultsFrom::TheRegistry,
        }
    }

    /// The subject of the call, after the guards, the check that the client is
    /// open and the check of turned-off sends and starts.
    ///
    /// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
    pub(crate) fn guarded_subject(
        &self,
        call: CallName,
        target: crate::refusal::SubjectTarget,
        form: CallForm,
    ) -> Result<RefusalSubject, Refusal> {
        if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), form) {
            raise_defect(DefectSubject::Call(call), cause);
        }
        check_open(&self.shared.stage, call);
        admitted_subject(self.settings().config().sends_and_starts(), call, target)
    }

    /// A connected value with the app codec and no Perennial connection: an
    /// outbox call uses the caller's connection only.
    pub(crate) fn detached_connected(&self) -> Connected {
        let codec = value_codec_of(&self.settings().config().codec);
        let capacity = name_capacity_of(self.settings().definitions());
        Connected::detached(codec, capacity)
    }

    /// The connected client for the call `call`.
    ///
    /// Errors: the refusal of the connect for the subject `subject`, when the
    /// call may answer it (`allowed`), or when the bound of the call passed.
    /// A connect that `close` ended is a defect.
    pub(crate) async fn connected(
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
            Err(NotConnected::SchemaCheck(SchemaCheckRefused::Stopped(stop))) => Err(
                refusal_of_failure(schema_stop_failure(&stop), subject.clone(), allowed),
            ),
            Err(NotConnected::SchemaCheck(SchemaCheckRefused::NoConnection { waited })) => {
                Err(refusal_of_failure(
                    Failure::refused(
                        RefusalKind::Transient(TransientCode::DatabasePoolWaitTimedOut),
                        &format!(
                            "no connection of the pool became free within {waited:?} for the \
                             schema check of the call"
                        ),
                    ),
                    subject.clone(),
                    allowed,
                ))
            }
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
            Err(NotConnected::Defect(defect)) => defect.raise(),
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
}
