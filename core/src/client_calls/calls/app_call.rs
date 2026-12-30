//! One call of the app, from its checks to its answer.
//!
//! [`ClientCalls::run_call`] is the one path of every call of the app. A call
//! gives its operation in one of two ways ([`OperationSource`]): the operation
//! is built already ([`ClientCore::run`](crate::client::ClientCore::run)), or the
//! request of the call builds it on the connected client
//! ([`ClientCore::run_wire`](crate::client::ClientCore::run_wire),
//! [`ClientCore::run_request`](crate::client::ClientCore::run_request)).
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
use crate::broker::connected::Connected;
use crate::client_calls::call_form::CallForm;
use crate::client_calls::connect_stage::{connected_stage_for, ConnectWait, NotConnected};
use crate::client_calls::give_up::{CallGiveUp, GiveUpAfter};
use crate::operations::dispatch::{new_build_asked_where_none_follows, Dispatched};
use crate::operations::operation::EarlierCall;
use crate::operations::repair::{dispatch_within_bound_or_build_again, BeforeFirstTry, CallBound};
use crate::operations::wire::operation::DefaultsFrom;
use crate::operations::{CallCopy, CallMode, CallOrigin, CoreOperation};
use perennial_core_model::refusal::{Refusal, RefusalSubject, SubjectTarget};

/// What the caller of one call of the app chose.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CallTerms {
    /// Whether the caller awaits the call or blocks its thread.
    pub(crate) form: CallForm,
    /// How long the call waits for a connect that runs.
    pub(crate) wait: ConnectWait,
    /// When the call gives up.
    pub(crate) give_up: CallGiveUp,
    /// Whether the caller sends the call for the first time.
    pub(crate) copy: CallCopy,
}

/// The future of the operation of a call.
pub(crate) type OperationOfCall<'a, O> =
    Pin<Box<dyn Future<Output = Result<O, Refusal>> + Send + 'a>>;

/// Where a call of the app takes its operation from.
pub(crate) trait OperationSource: Send {
    /// The operation of the call.
    type Operation: CoreOperation;

    /// The target that a refusal names before the operation runs.
    fn target(&self) -> SubjectTarget;

    /// The earlier call that the call names
    /// ([`CoreOperation::earlier_call`]).
    fn earlier_call(&self) -> EarlierCall;

    /// The operation for the client `connected` of `core`. It writes nothing.
    /// The options of the registry that the call leaves out come from
    /// `defaults`. A call whose connect or build got a transient refusal asks
    /// again, and so does a call whose operation asked for a new build
    /// ([`Dispatched::BuildAgain`]): that build reads the registry.
    ///
    /// Errors: the refusal of the build.
    fn operation_on<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        connected: &'a Connected,
        defaults: DefaultsFrom,
    ) -> OperationOfCall<'a, Self::Operation>;
}

/// The source of a call whose operation is built already. Moves the operation
/// out on the first build without cloning it.
pub(crate) struct BuiltOperation<O>(Option<O>);

impl<O: CoreOperation> BuiltOperation<O> {
    pub(crate) fn new(op: O) -> Self {
        Self(Some(op))
    }
}

impl<O: CoreOperation> OperationSource for BuiltOperation<O> {
    type Operation = O;

    fn target(&self) -> SubjectTarget {
        self.0
            .as_ref()
            .expect("BuiltOperation::target called before operation_on")
            .target()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.0
            .as_ref()
            .expect("BuiltOperation::earlier_call called before operation_on")
            .earlier_call()
    }

    /// The maker of the operation gave every option, so `_defaults` names
    /// nothing that this source reads.
    fn operation_on<'a>(
        &'a mut self,
        _core: &'a ClientCalls,
        _connected: &'a Connected,
        _defaults: DefaultsFrom,
    ) -> OperationOfCall<'a, O> {
        let op = self
            .0
            .take()
            .expect("BuiltOperation::operation_on called at most once");
        Box::pin(std::future::ready(Ok(op)))
    }
}

/// The answer of the operation that the source `S` gives.
type AnswerOf<S> = <<S as OperationSource>::Operation as CoreOperation>::Answer;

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
    ///    ([`dispatch_within_bound_or_build_again`]). An operation that was made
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
    pub(crate) async fn run_call<S: OperationSource>(
        &self,
        source: S,
        terms: CallTerms,
    ) -> Result<AnswerOf<S>, Refusal> {
        let result = self.run_steps_of_call(source, terms).await;
        self.faults
            .end_of_call(<S::Operation as CoreOperation>::CALL);
        #[cfg(test)]
        crate::operations::code_set_pins::refusal_of_type_must_be_in_the_model::<S::Operation, _>(
            &result,
        );
        result
    }

    /// The steps of [`ClientCalls::run_call`].
    async fn run_steps_of_call<S: OperationSource>(
        &self,
        source: S,
        terms: CallTerms,
    ) -> Result<AnswerOf<S>, Refusal> {
        let within = CallBound {
            bound: self.bound_of_call(terms.wait, terms.give_up),
            started: tokio::time::Instant::now(),
            counts: &self.repairs,
        };
        let call = <S::Operation as CoreOperation>::CALL;
        let subject = self.guarded_subject(call, source.target(), terms.form)?;
        if let Some(answer) = self
            .answer_on_never_installed::<S::Operation>(terms.wait)
            .await
        {
            return Ok(answer);
        }
        let mode = CallMode {
            origin: CallOrigin::App,
            copy: terms.copy,
        };
        let mut source = source;
        // The first build may take the options that the call leaves out from the memory
        // of the pool. When the registry gives other options, that operation writes
        // nothing and asks for a new build. The second build reads the registry, so its
        // operation never asks, and its tries are the tries of the call.
        for defaults in [DefaultsFrom::TheMemoryOfThePool, DefaultsFrom::TheRegistry] {
            let (connected, operation) = self
                .ready_for_first_try((&mut source, defaults), &subject, terms.wait, &within)
                .await?;
            let _until_the_answer = connected.register_write_call(operation.is_write());
            let dispatched = dispatch_within_bound_or_build_again(
                &connected,
                operation,
                mode,
                &self.faults,
                &within,
            )
            .await;
            match dispatched {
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

    /// The answer of a call that needs no schema, when the database was never
    /// installed: `Some` only for an operation that states one
    /// ([`CoreOperation::ANSWER_ON_NEVER_INSTALLED`]) and a connect that met
    /// no schema `perennial`. Every other state of the connect is for the call
    /// itself to meet, the schema check of a connected client too: a wait for
    /// a connection here would come before the one of the call. The check
    /// connects as the call does and keeps no state.
    async fn answer_on_never_installed<O: CoreOperation>(
        &self,
        wait: ConnectWait,
    ) -> Option<O::Answer> {
        let answer = O::ANSWER_ON_NEVER_INSTALLED?;
        match connected_stage_for(&self.shared, O::CALL, wait).await {
            Err(NotConnected::NeverInstalled(_)) => Some(answer()),
            Ok(_)
            | Err(
                NotConnected::AttemptFailed(_)
                | NotConnected::BoundPassed
                | NotConnected::Closed
                | NotConnected::Defect(_)
                | NotConnected::AttemptLost
                | NotConnected::SchemaCheck(_),
            ) => None,
        }
    }

    /// The connected client and the operation of `source`, for the call at
    /// `subject`, built with the left-out options from `defaults`. A transient
    /// refusal of the connect or of the build runs both again, inside `within`.
    ///
    /// Errors: the answer of a call that got no first try, as
    /// [`BeforeFirstTry::pause_after`] gives it.
    async fn ready_for_first_try<S: OperationSource>(
        &self,
        (source, defaults): (&mut S, DefaultsFrom),
        subject: &RefusalSubject,
        wait: ConnectWait,
        within: &CallBound<'_>,
    ) -> Result<(Arc<Connected>, S::Operation), Refusal> {
        let earlier = source.earlier_call();
        let mut steps = BeforeFirstTry::new(subject, &earlier, within);
        loop {
            match self
                .connected_with_operation((&mut *source, defaults), subject, wait)
                .await
            {
                Ok(ready) => return Ok(ready),
                Err(refusal) => steps.pause_after(refusal).await?,
            }
        }
    }

    /// One run of the steps before the first try: the connect of the client,
    /// then the operation of `source` on it, built with the left-out options
    /// from `defaults`.
    ///
    /// Errors: the refusal of the connect or of the build.
    async fn connected_with_operation<S: OperationSource>(
        &self,
        (source, defaults): (&mut S, DefaultsFrom),
        subject: &RefusalSubject,
        wait: ConnectWait,
    ) -> Result<(Arc<Connected>, S::Operation), Refusal> {
        let connected = self
            .connected(
                <S::Operation as CoreOperation>::CALL,
                subject,
                <S::Operation as CoreOperation>::REFUSALS,
                wait,
            )
            .await?;
        let operation = source.operation_on(self, &connected, defaults).await?;
        Ok((connected, operation))
    }
}
