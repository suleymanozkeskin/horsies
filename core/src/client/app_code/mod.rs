//! The calls of the app that read or run its own code: the live check compares the
//! code with the database, and the replay test runs the durable bodies. No attempt
//! reaches them. They cross the wire as every call of the app does.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod live_check_wire;
mod replay_test_wire;

use std::sync::Arc;

use serde_json::Value;

use crate::check::CheckedApp;
use crate::client::{CallForm, CallGiveUp, ClientCore, ConnectWait, Connected};
use crate::live_check::call::CheckLive;
use crate::live_check::replay_test::ReplayTest;
use perennial_core_model::own_frame::in_own_frame;
use perennial_core_model::refusal::{Failure, Refusal, SubjectTarget};
use perennial_core_model::wire::read::{ReadWire, ValueArea};
use perennial_core_model::wire::shape::WireShape;
use perennial_core_model::wire::write::WriteWire;
use perennial_core_operations::client_calls::calls::app_call::{
    BuildOfCall, CallTerms, OperationSource,
};
use perennial_core_operations::client_calls::calls::ClientCalls;
use perennial_core_operations::client_calls::checked_settings::CheckedSettings;
use perennial_core_operations::operations::call_list::AppCodeName;
use perennial_core_operations::operations::operation::EarlierCall;
use perennial_core_operations::operations::prepare::refusal_at_prepare;
use perennial_core_operations::operations::wire::families::feed_ops::ReplayTestRequest;
use perennial_core_operations::operations::wire::operation::{
    BuildFailure, DefaultsFrom, ReachedFrom, WireAnswer, WireCallKind,
};
use perennial_core_operations::operations::wire::run::{
    encode_answer, read_back, read_request, refusal_of_build, FullCallQueue,
};
use perennial_core_operations::operations::wire::schema::{OperationSchema, WireEntry};
use perennial_core_operations::operations::{CallCopy, CoreOperation};
use perennial_core_store::broker::wire_forms::feed_ops_kit::NoArguments;

/// An operation of the app that is made from the checked settings of the client and
/// the code of the app.
pub trait AppCodeOperation: CoreOperation<Answer: WriteWire + ReadWire> {
    /// The wire name: the `op` member of the metadata.
    const NAME: &'static str;
    /// Whether the operation changes database state.
    const KIND: WireCallKind;
    /// The members of `args`.
    type Request: ReadWire + WriteWire + Send;

    /// The operation of `request` for the client of `settings` and `app`. Pure.
    ///
    /// Errors: the refusal of a value of the request.
    fn of_request(
        request: &Self::Request,
        settings: &CheckedSettings,
        app: &CheckedApp,
    ) -> Result<Self, Failure>;
}

impl AppCodeOperation for ReplayTest {
    const NAME: &'static str = AppCodeName::ReplayTest.text();
    const KIND: WireCallKind = AppCodeName::ReplayTest.kind();
    type Request = ReplayTestRequest;

    /// The replay runs the durable bodies of the code of the client.
    fn of_request(
        request: &ReplayTestRequest,
        settings: &CheckedSettings,
        app: &CheckedApp,
    ) -> Result<Self, Failure> {
        let max_runs = request.max_runs()?;
        Ok(ReplayTest::new(
            Arc::clone(&app.code),
            Arc::clone(settings.definitions()),
            max_runs,
        ))
    }
}

impl AppCodeOperation for CheckLive {
    const NAME: &'static str = AppCodeName::CheckLive.text();
    const KIND: WireCallKind = AppCodeName::CheckLive.kind();
    type Request = NoArguments;

    /// The check compares the definitions, the code and the settings of the
    /// client with its database.
    fn of_request(
        _request: &NoArguments,
        settings: &CheckedSettings,
        app: &CheckedApp,
    ) -> Result<Self, Failure> {
        Ok(CheckLive::of_client(settings, app))
    }
}

/// The schema of the operation `O`, whose Rust type has the name `rust_type`.
const fn schema_of<O: AppCodeOperation>(rust_type: &'static str) -> OperationSchema
where
    O::Request: WireShape,
    O::Answer: WireShape,
{
    OperationSchema {
        name: O::NAME,
        rust_type,
        call: O::CALL,
        entry: WireEntry::Client,
        reached_from: ReachedFrom::AppOnly,
        kind: O::KIND,
        request: <O::Request as WireShape>::SHAPE,
        answer: <O::Answer as WireShape>::SHAPE,
        refusals: O::REFUSALS,
    }
}

/// The schema of every operation of the app code.
pub(crate) const SCHEMAS: &[OperationSchema] = &[
    schema_of::<ReplayTest>("ReplayTest"),
    schema_of::<CheckLive>("CheckLive"),
];

/// The rewrite of the request of every operation of the app code, by wire name.
#[cfg(test)]
pub(crate) const REWRITES: &[(
    &str,
    perennial_core_operations::operations::wire::schema::Rewrite,
)] = &[
    (
        <ReplayTest as AppCodeOperation>::NAME,
        perennial_core_operations::operations::wire::schema::rewrite::<
            <ReplayTest as AppCodeOperation>::Request,
        >,
    ),
    (
        <CheckLive as AppCodeOperation>::NAME,
        perennial_core_operations::operations::wire::schema::rewrite::<
            <CheckLive as AppCodeOperation>::Request,
        >,
    ),
];

/// The rewrite of the answer of every operation of the app code, by wire name.
#[cfg(test)]
pub(crate) const ANSWER_REWRITES: &[(
    &str,
    perennial_core_operations::operations::wire::schema::Rewrite,
)] = &[
    (
        <ReplayTest as AppCodeOperation>::NAME,
        perennial_core_operations::operations::wire::schema::rewrite::<
            <ReplayTest as CoreOperation>::Answer,
        >,
    ),
    (
        <CheckLive as AppCodeOperation>::NAME,
        perennial_core_operations::operations::wire::schema::rewrite::<
            <CheckLive as CoreOperation>::Answer,
        >,
    ),
];

/// One wire call of an operation of the app code: what the metadata and the
/// value area give.
#[derive(Clone, Copy)]
pub(crate) struct AppCodeCall<'a> {
    pub(crate) args: &'a Value,
    pub(crate) area: ValueArea<'a>,
    pub(crate) form: CallForm,
    pub(crate) give_up: CallGiveUp,
}

/// Runs the operation `name` for the call `call` of the client `core`.
///
/// Errors: the refusal of the call. A shape failure raises the defect
/// `CallShapeRefused`.
pub(crate) async fn run(
    name: AppCodeName,
    core: &ClientCore,
    call: AppCodeCall<'_>,
) -> Result<WireAnswer, Refusal> {
    match name {
        AppCodeName::ReplayTest => in_own_frame(|| run_one::<ReplayTest>(core, call)).await,
        AppCodeName::CheckLive => in_own_frame(|| run_one::<CheckLive>(core, call)).await,
    }
}

/// The refusal of a call of the operation `name` of a client that has the most
/// calls in flight that it may have. Reads nothing.
pub(crate) fn refuse_at_full_queue(name: AppCodeName, full: FullCallQueue) -> Refusal {
    fn refusal_of<O: AppCodeOperation>(full: FullCallQueue) -> Refusal {
        refusal_at_prepare(
            O::CALL,
            SubjectTarget::NoTarget,
            full.failure(),
            O::REFUSALS,
        )
    }
    match name {
        AppCodeName::ReplayTest => refusal_of::<ReplayTest>(full),
        AppCodeName::CheckLive => refusal_of::<CheckLive>(full),
    }
}

/// Reads the request of the operation `O` from `call` and runs it.
async fn run_one<O: AppCodeOperation>(
    core: &ClientCore,
    call: AppCodeCall<'_>,
) -> Result<WireAnswer, Refusal> {
    let request: O::Request = read_request(
        O::CALL,
        SubjectTarget::NoTarget,
        call.args,
        call.area,
        O::REFUSALS,
    )?;
    let answer = run_read_request::<O>(core, request, call.form, call.give_up).await?;
    Ok(encode_answer(&answer))
}

/// Runs the operation `O` of a request that passed the reader of the wire.
async fn run_read_request<O: AppCodeOperation>(
    core: &ClientCore,
    request: O::Request,
    form: CallForm,
    give_up: CallGiveUp,
) -> Result<O::Answer, Refusal> {
    let source = AppCodeSource::<O> {
        request,
        app: core.app(),
    };
    let terms = CallTerms {
        form,
        wait: ConnectWait::ForConnectBound,
        give_up,
        copy: CallCopy::First,
    };
    core.calls().run_call(source, terms).await
}

/// The source of a call of the operation `O`: each build makes the operation from
/// the request, the settings of the client and the code of the app.
struct AppCodeSource<'a, O: AppCodeOperation> {
    request: O::Request,
    app: &'a CheckedApp,
}

impl<O: AppCodeOperation> OperationSource for AppCodeSource<'_, O> {
    type Operation = O;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn earlier_call(&self) -> EarlierCall {
        EarlierCall::NoneNamed
    }

    /// The operation takes no option from the registry, so `_defaults` names
    /// nothing that this source reads.
    fn build_into<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        _connected: &'a Connected,
        _defaults: DefaultsFrom,
        operation: &'a mut Option<O>,
    ) -> BuildOfCall<'a> {
        let built = O::of_request(&self.request, core.settings(), self.app)
            .map(|built| *operation = Some(built))
            .map_err(|failure| {
                refusal_of_build(
                    O::CALL,
                    SubjectTarget::NoTarget,
                    BuildFailure::Failed(failure),
                    O::REFUSALS,
                )
            });
        Box::pin(std::future::ready(built))
    }
}

impl ClientCore {
    /// Runs the operation `O` of the app code from its typed request: the typed form
    /// of [`ClientCore::run_wire`] for these operations, as
    /// [`ClientCore::run_request`] is for the others.
    ///
    /// Errors: the refusal of the call. A defect panics with a
    /// [`PerennialDefect`](perennial_core_model::refusal::PerennialDefect) payload.
    pub async fn run_app_code_request<O: AppCodeOperation>(
        &self,
        request: O::Request,
        form: CallForm,
        give_up: CallGiveUp,
    ) -> Result<O::Answer, Refusal> {
        let request = read_back(O::CALL, SubjectTarget::NoTarget, O::REFUSALS, &request)?;
        run_read_request::<O>(self, request, form, give_up).await
    }
}
