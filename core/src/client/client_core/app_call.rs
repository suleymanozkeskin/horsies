//! One call of the app, from its checks to its answer.
//!
//! [`ClientCore::run_call`] is the one path of every call of the app. A call
//! gives its operation in one of two ways ([`OperationSource`]): the operation
//! is built already ([`ClientCore::run`]), or the request of the call builds it
//! on the connected client ([`ClientCore::run_wire`],
//! [`ClientCore::run_request`]).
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

use super::ClientCore;
use crate::client::connect_stage::{connected_stage_for, ConnectWait, NotConnected};
use crate::client::{CallForm, CallGiveUp, Connected, GiveUpAfter};
use crate::operations::operation::EarlierCall;
use crate::operations::repair::{dispatch_within_bound, BeforeFirstTry, CallBound};
use crate::operations::{CallCopy, CallMode, CallOrigin, CoreOperation};
use crate::refusal::{Refusal, RefusalSubject, SubjectTarget};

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
    /// A call whose connect or build got a transient refusal asks again.
    ///
    /// Errors: the refusal of the build.
    fn operation_on<'a>(
        &'a mut self,
        core: &'a ClientCore,
        connected: &'a Connected,
    ) -> OperationOfCall<'a, Self::Operation>;
}

/// The source of a call whose operation is built already.
pub(crate) struct BuiltOperation<O>(pub(crate) O);

impl<O: CoreOperation> OperationSource for BuiltOperation<O> {
    type Operation = O;

    fn target(&self) -> SubjectTarget {
        self.0.target()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.0.earlier_call()
    }

    fn operation_on<'a>(
        &'a mut self,
        _core: &'a ClientCore,
        _connected: &'a Connected,
    ) -> OperationOfCall<'a, O> {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }
}

/// The answer of the operation that the source `S` gives.
type AnswerOf<S> = <<S as OperationSource>::Operation as CoreOperation>::Answer;

impl ClientCore {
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
    ///    ([`dispatch_within_bound`]).
    ///
    /// The bound of the call holds the steps 2 to 4.
    ///
    /// Errors: the refusal of the step that ended the call. A defect panics
    /// with a [`HorsiesDefect`](crate::refusal::HorsiesDefect) payload.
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

    /// The steps of [`ClientCore::run_call`].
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
        let (connected, operation) = self
            .ready_for_first_try(source, &subject, terms.wait, &within)
            .await?;
        let mode = CallMode {
            origin: CallOrigin::App,
            copy: terms.copy,
        };
        dispatch_within_bound(&connected, operation, mode, &self.faults, &within).await
    }

    /// The bound of a call: the bound that the call names, or the
    /// `give_up_after` of the app; a call that waits for its connect as
    /// `wait` says keeps its own length when that is shorter.
    fn bound_of_call(&self, wait: ConnectWait, give_up: CallGiveUp) -> GiveUpAfter {
        let base = give_up.bound_given(self.shared.checked.config().give_up_after());
        match wait {
            ConnectWait::ForConnectBound => base,
            ConnectWait::UpTo(length) => base.shortened_to(length),
        }
    }

    /// The answer of a call that needs no schema, when the database was never
    /// installed: `Some` only for an operation that states one
    /// ([`CoreOperation::ANSWER_ON_NEVER_INSTALLED`]) and a connect that met
    /// no schema `horsies`. Every other state of the connect is for the call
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
    /// `subject`. A transient refusal of the connect or of the build runs both
    /// again, inside `within`.
    ///
    /// Errors: the answer of a call that got no first try, as
    /// [`BeforeFirstTry::pause_after`] gives it.
    async fn ready_for_first_try<S: OperationSource>(
        &self,
        mut source: S,
        subject: &RefusalSubject,
        wait: ConnectWait,
        within: &CallBound<'_>,
    ) -> Result<(Arc<Connected>, S::Operation), Refusal> {
        let earlier = source.earlier_call();
        let mut steps = BeforeFirstTry::new(subject, &earlier, within);
        loop {
            match self
                .connected_with_operation(&mut source, subject, wait)
                .await
            {
                Ok(ready) => return Ok(ready),
                Err(refusal) => steps.pause_after(refusal).await?,
            }
        }
    }

    /// One run of the steps before the first try: the connect of the client,
    /// then the operation of `source` on it.
    ///
    /// Errors: the refusal of the connect or of the build.
    async fn connected_with_operation<S: OperationSource>(
        &self,
        source: &mut S,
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
        let operation = source.operation_on(self, &connected).await?;
        Ok((connected, operation))
    }
}
