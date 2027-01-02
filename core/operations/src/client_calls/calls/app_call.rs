//! One call of the app, from its checks to its answer.
//!
//! [`ClientCalls::run_call`] is the one path of every call of the app. A call
//! gives its operation in one of two ways ([`OperationSource`]): the operation
//! is built already ([`ClientCore::run`](perennial_core::client::ClientCore::run)), or the
//! request of the call builds it on the connected client
//! ([`ClientCore::run_wire`](perennial_core::client::ClientCore::run_wire),
//! [`ClientCore::run_request`](perennial_core::client::ClientCore::run_request)).
//!
//! One bound (`give_up_after`) holds the whole call. The connect of the client
//! and the build of the operation write nothing, so a transient refusal of one
//! of them runs both again inside the bound.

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

use super::ClientCalls;
use crate::client_calls::call_form::CallForm;
use crate::client_calls::connect_stage::{connected_stage_for, ConnectWait, NotConnected};
use crate::client_calls::give_up::{CallGiveUp, GiveUpAfter};
use crate::client_calls::guarded_call::raise_defect;
use crate::operations::call_in_place::{AnswerOf, AppCall, CallFacts, CallOf, OnNeverInstalled};
use crate::operations::dispatch::{new_build_asked_where_none_follows, Dispatched};
use crate::operations::operation::EarlierCall;
use crate::operations::repair::{dispatch_call, BeforeFirstTry, CallBound};
use crate::operations::wire::operation::DefaultsFrom;
use crate::operations::{CallCopy, CallMode, CallOrigin, CoreOperation};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::refusal::{
    DefectCause, DefectSubject, Refusal, RefusalSubject, SubjectTarget,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::pools::CloseWaitsFor;

/// What the caller of one call of the app chose.
#[derive(Debug, Clone, Copy)]
pub struct CallTerms {
    /// Whether the caller awaits the call or blocks its thread.
    pub form: CallForm,
    /// How long the call waits for a connect that runs.
    pub wait: ConnectWait,
    /// When the call gives up.
    pub give_up: CallGiveUp,
    /// Whether the caller sends the call for the first time.
    pub copy: CallCopy,
}

/// The future of one build of the operation of a call.
pub type BuildOfCall<'a> = Pin<Box<dyn Future<Output = Result<(), Refusal>> + Send + 'a>>;

/// Where a call of the app takes its operation from.
pub trait OperationSource: Send {
    /// The operation of the call.
    type Operation: CoreOperation;

    /// The target that a refusal names before the operation runs.
    fn target(&self) -> SubjectTarget;

    /// The earlier call that the call names
    /// ([`CoreOperation::earlier_call`]).
    fn earlier_call(&self) -> EarlierCall;

    /// Builds the operation for the client `connected` of `core` and puts it into
    /// `operation`, so the future does not name its type. It writes nothing.
    /// The options of the registry that the call leaves out come from
    /// `defaults`. A call whose connect or build got a transient refusal asks
    /// again, and so does a call whose operation asked for a new build
    /// ([`Dispatched::BuildAgain`]): that build reads the registry.
    ///
    /// Errors: the refusal of the build; `operation` is as it was.
    fn build_into<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        connected: &'a Connected,
        defaults: DefaultsFrom,
        operation: &'a mut Option<Self::Operation>,
    ) -> BuildOfCall<'a>;
}

/// The source of a call whose operation is built already. Moves the operation
/// out on the first build without cloning it.
pub struct BuiltOperation<O>(Option<O>);

impl<O: CoreOperation> BuiltOperation<O> {
    pub fn new(op: O) -> Self {
        Self(Some(op))
    }

    /// The source of a call that has its operation already.
    pub const fn given() -> Self {
        Self(None)
    }
}

impl<O: CoreOperation> OperationSource for BuiltOperation<O> {
    type Operation = O;

    fn target(&self) -> SubjectTarget {
        self.0
            .as_ref()
            .expect("BuiltOperation::target called before build_into")
            .target()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.0
            .as_ref()
            .expect("BuiltOperation::earlier_call called before build_into")
            .earlier_call()
    }

    /// The maker of the operation gave every option, so `_defaults` names
    /// nothing that this source reads.
    fn build_into<'a>(
        &'a mut self,
        _core: &'a ClientCalls,
        _connected: &'a Connected,
        _defaults: DefaultsFrom,
        operation: &'a mut Option<O>,
    ) -> BuildOfCall<'a> {
        let op = self
            .0
            .take()
            .expect("BuiltOperation::build_into called at most once");
        *operation = Some(op);
        Box::pin(std::future::ready(Ok(())))
    }
}

impl ClientCalls {
    /// Runs one call of the app with the operation of `source`, as `terms`
    /// says. Steps, in order:
    ///
    /// 1. the guards, the check that the client is open, and the refusal of a
    ///    creating call on a client that turned off sends and starts;
    /// 2. the answer of a call that needs no schema, on a database that was
    ///    never installed ([`CoreOperation::ANSWER_ON_NEVER_INSTALLED`]);
    /// 3. the lazy connect and the operation of `source`: a transient refusal
    ///    of either runs both again;
    /// 4. the operation, with its retry and its repair
    ///    ([`dispatch_call`]). An operation that was made
    ///    with remembered options of the registry asks for a new build when the
    ///    registry gives other options and no copy of it is written or can be:
    ///    then the steps 3 and 4 run once more, and that build reads the
    ///    registry. A close of the client waits for a call that writes
    ///    ([`Connected::register_write_call`]).
    ///
    /// The bound of the call holds the steps 2 to 4.
    ///
    /// Errors: the refusal of the step that ended the call. A defect panics
    /// with a [`PerennialDefect`](perennial_core_model::refusal::PerennialDefect) payload.
    pub async fn run_call<S: OperationSource>(
        &self,
        source: S,
        terms: CallTerms,
    ) -> Result<AnswerOf<S>, Refusal> {
        let mut call = CallOf::new(source);
        let ended = self.run_steps_of_call(&mut call, terms).await;
        self.faults.end_of_call(call.facts().call);
        let result = ended.map(|()| call.into_answer());
        #[cfg(any(test, feature = "test-support"))]
        crate::operations_test_support::code_sets::refusal_of_type_must_be_in_the_model::<
            S::Operation,
            _,
        >(&result);
        result
    }

    /// The steps of [`ClientCalls::run_call`]. They name no type of an operation, so they are
    /// compiled once. A call that ended well has its answer ([`CallOf::into_answer`]).
    #[compiled_once]
    async fn run_steps_of_call(
        &self,
        call: &mut dyn AppCall,
        terms: CallTerms,
    ) -> Result<(), Refusal> {
        let within = CallBound {
            bound: self.bound_of_call(terms.wait, terms.give_up),
            started: tokio::time::Instant::now(),
            counts: &self.repairs,
        };
        let facts = call.facts();
        let subject = self.guarded_subject(facts.call, call.target_of_request(), terms.form)?;
        if self.needs_no_schema(facts, terms.wait).await {
            call.answer_as_never_installed();
            return Ok(());
        }
        let mode = CallMode {
            origin: CallOrigin::App,
            copy: terms.copy,
        };
        // The first build may take the options that the call leaves out from the memory
        // of the pool. When the registry gives other options, that operation writes
        // nothing and asks for a new build. The second build reads the registry, so its
        // operation never asks, and its tries are the tries of the call.
        for defaults in [DefaultsFrom::TheMemoryOfThePool, DefaultsFrom::TheRegistry] {
            let connected = self
                .ready_for_first_try((&mut *call, defaults), &subject, terms.wait, &within)
                .await?;
            let _until_the_answer = match connected.register_write_call(call.is_write()) {
                CloseWaitsFor::ClosedBefore => raise_defect(
                    DefectSubject::Call(call.facts().call),
                    DefectCause::ClientClosedDuringCall,
                ),
                registered @ (CloseWaitsFor::ThisWrite(_) | CloseWaitsFor::NotThisCall) => {
                    registered
                }
            };
            match dispatch_call(&connected, call, mode, &self.faults, &within).await {
                Dispatched::Ended(answered) => return answered,
                Dispatched::BuildAgain => {}
            }
        }
        new_build_asked_where_none_follows()
    }

    /// The bound of a call: the bound that the call names, or the
    /// `give_up_after` of the app; a call that waits for its connect as
    /// `wait` says keeps its own length when that is shorter.
    fn bound_of_call(&self, wait: ConnectWait, give_up: CallGiveUp) -> GiveUpAfter {
        let base = give_up.bound_given(self.settings().config().give_up_after());
        match wait {
            ConnectWait::ForConnectBound => base,
            ConnectWait::UpTo(length) => base.shortened_to(length),
        }
    }

    /// Whether the call of `facts` answers without a schema, because the database was never
    /// installed: only a call that states such an answer
    /// ([`OnNeverInstalled::Answers`]) does, and only after a connect that met
    /// no schema `perennial`. Every other state of the connect is for the call
    /// itself to meet, the schema check of a connected client too: a wait for
    /// a connection here would come before the one of the call. The check
    /// connects as the call does and keeps no state.
    async fn needs_no_schema(&self, facts: &CallFacts, wait: ConnectWait) -> bool {
        match facts.on_never_installed {
            OnNeverInstalled::Refuses => return false,
            OnNeverInstalled::Answers => {}
        }
        match connected_stage_for(&self.shared, facts.call, wait).await {
            Err(NotConnected::NeverInstalled(_)) => true,
            Ok(_)
            | Err(
                NotConnected::AttemptFailed(_)
                | NotConnected::BoundPassed
                | NotConnected::Closed
                | NotConnected::Defect(_)
                | NotConnected::AttemptLost
                | NotConnected::SchemaCheck(_),
            ) => false,
        }
    }

    /// The connected client for the call at `subject`, after the build of `call` with the
    /// left-out options from `defaults`. A transient
    /// refusal of the connect or of the build runs both again, inside `within`.
    ///
    /// Errors: the answer of a call that got no first try, as
    /// [`BeforeFirstTry::pause_after`] gives it.
    async fn ready_for_first_try(
        &self,
        (call, defaults): (&mut dyn AppCall, DefaultsFrom),
        subject: &RefusalSubject,
        wait: ConnectWait,
        within: &CallBound<'_>,
    ) -> Result<Arc<Connected>, Refusal> {
        let earlier = call.earlier_call_of_request();
        let mut steps = BeforeFirstTry::new(subject, &earlier, within);
        loop {
            match self
                .connected_and_built((&mut *call, defaults), subject, wait)
                .await
            {
                Ok(connected) => return Ok(connected),
                Err(refusal) => steps.pause_after(refusal).await?,
            }
        }
    }

    /// One run of the steps before the first try: the connect of the client,
    /// then the build of `call` on it, with the left-out options from `defaults`.
    ///
    /// Errors: the refusal of the connect or of the build.
    async fn connected_and_built(
        &self,
        (call, defaults): (&mut dyn AppCall, DefaultsFrom),
        subject: &RefusalSubject,
        wait: ConnectWait,
    ) -> Result<Arc<Connected>, Refusal> {
        let facts = call.facts();
        let connected = self
            .connected(facts.call, subject, facts.refusals, wait)
            .await?;
        call.build(self, &connected, defaults).await?;
        Ok(connected)
    }
}
