//! The calls of an app from their wire form or from their typed request, and the calls
//! in the transaction of the caller: the entries that a client library uses.
//!
//! The steps of a call are in [`run`](perennial_core_operations::operations::wire::run).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::app_code::{self, AppCodeCall};
use crate::client::{CallForm, CallGiveUp, CallerTransaction, ClientCore, ClientFamily};
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{PerennialDefect, Refusal};
use perennial_core_model::wire::read::{ShapeCause, ShapeRefused, ValueArea};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_operations::client_calls::connect_stage::output_or_panic;
use perennial_core_operations::operations::call_list::{caller_operation_of, AppOperation};
use perennial_core_operations::operations::caller::failure::lift_refusal;
use perennial_core_operations::operations::wire::families::caller;
use perennial_core_operations::operations::wire::operation::{WireCallerOperation, WireOperation};
use perennial_core_operations::operations::wire::run::{
    build_caller_operation, parse_meta, raise_shape, read_back, reply_of,
    reply_of_refused_by_client, AppCall, CallerCallMeta, CallerWireRequest, FullCallQueue,
    RequestOfCall, UnsentCause, WireHost, WireRequest,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply, WIRE_META_MAXIMUM};

impl ClientCore {
    /// Runs the operation `O` of a typed request as a call of the app: the
    /// typed form of [`ClientCore::run_wire`], with the same steps and the same
    /// answers. The request is written to its wire form and read back, so
    /// every bound of a wire call applies; a user value keeps the check of
    /// its construction.
    ///
    /// Errors: the refusal of the call: `InvalidCall` for a value outside its
    /// bound, or the refusal of the connect, of the build (for example
    /// `TASK_NOT_REGISTERED`) or of the operation. A defect panics with a
    /// [`PerennialDefect`] payload.
    pub async fn run_request<O: WireOperation>(
        &self,
        request: O::Request,
        form: CallForm,
        give_up: CallGiveUp,
    ) -> Result<O::Answer, Refusal> {
        let target = O::target_of(&request);
        let mut out = WireOut::read_back();
        let args = request.write(&mut out);
        drop(request);
        let (values, kept) = out.into_kept();
        let area = ValueArea::of_kept(&values, &kept);
        let source = RequestOfCall::<O>::read(target, &args, area)?;
        let terms = source.terms(form, give_up);
        self.calls().run_call(source, terms).await
    }

    /// Builds the operation `O` of a caller's transaction from its typed
    /// request, for [`ClientCore::run_caller`]. The request passes the reader
    /// of the wire, as in [`ClientCore::run_request`]; then come the guards,
    /// the check of turned-off sends and starts, the lazy connect and the
    /// build. Writes nothing.
    ///
    /// Errors: the refusal of the step that ended the build. A defect panics
    /// with a [`PerennialDefect`] payload.
    pub async fn build_caller<O: WireCallerOperation>(
        &self,
        request: O::Request,
        form: CallForm,
    ) -> Result<O, Refusal> {
        let target = O::target_of(&request);
        let request = read_back(O::CALL, target, O::REFUSALS, &request)?;
        build_caller_operation::<O>(self.calls(), request, form).await
    }
}

/// The reply to the call `call` of a client library of the family `family` that has
/// the most calls in flight that it may have: the refusal
/// `CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED` of the call, or the refusal of its
/// request when a value is outside its bound. Connects to nothing and sends
/// nothing.
///
/// Metadata that has not the shape of its operation raises the defect
/// `CallShapeRefused`.
pub fn refuse_app_call(call: &AppCall, family: ClientFamily, full: FullCallQueue) -> WireReply {
    let (_, args, _) = call.meta.op_args_and_give_up();
    let refusal = match call.operation {
        AppOperation::Call(operation) => {
            operation.refuse_without_run(args, &call.values, UnsentCause::CallQueueFull(full))
        }
        AppOperation::AppCode(name) => app_code::refuse_at_full_queue(name, full),
    };
    reply_of(Err(refusal), family)
}

impl ClientCore {
    /// Runs one call of the app from its wire form: JSON metadata plus the
    /// value bytes. A refusal is a [`WireReply::Refused`]. A defect panics
    /// with a [`PerennialDefect`] payload.
    pub async fn run_wire(&self, call: WireCall, form: CallForm) -> WireReply {
        self.run_app_call(AppCall::read(call), form).await
    }

    /// Runs one call of the app that the core has read. The reply and the
    /// defects are the ones of [`Self::run_wire`].
    pub async fn run_app_call(&self, call: AppCall, form: CallForm) -> WireReply {
        self.reply_of_app_call(call, form, CallGiveUp::AppDefault)
            .await
    }

    /// [`Self::run_app_call`] for a client that has a bound of its own
    /// (`with_give_up_after`): `of_the_client` is the bound of a call whose
    /// metadata names none.
    pub fn run_app_call_of(
        &self,
        call: AppCall,
        form: CallForm,
        of_the_client: CallGiveUp,
    ) -> EntryFuture<'_, WireReply> {
        Box::pin(self.reply_of_app_call(call, form, of_the_client))
    }

    /// The body of [`Self::run_app_call_of`].
    async fn reply_of_app_call(
        &self,
        call: AppCall,
        form: CallForm,
        of_the_client: CallGiveUp,
    ) -> WireReply {
        let AppCall {
            meta,
            operation,
            values,
            ..
        } = call;
        let (_, args, of_the_call) = meta.op_args_and_give_up();
        let give_up = match of_the_call {
            CallGiveUp::AppDefault => of_the_client,
            CallGiveUp::Own(_) => of_the_call,
        };
        let area = ValueArea::new(&values);
        let result = match operation {
            AppOperation::Call(operation) => {
                let request = WireRequest {
                    host: WireHost::App(self.calls()),
                    args,
                    area,
                    form,
                    give_up,
                };
                operation.run(request).await
            }
            AppOperation::AppCode(name) => {
                let call = AppCodeCall {
                    args,
                    area,
                    form,
                    give_up,
                };
                app_code::run(name, self, call).await
            }
        };
        #[cfg(test)]
        perennial_core_operations::operations_test_support::code_sets::refusal_must_be_in_the_model(
            meta.op_args_and_give_up().0,
            &result,
        );
        reply_of(result, self.family())
    }

    /// Runs one call inside the caller's transaction `caller` from its wire
    /// form. A refusal is a [`WireReply::Refused`], and it leaves the
    /// transaction able only to roll back. The metadata
    /// `{"refused_by_client": call name}` names a call that the client refused
    /// itself: it leaves the transaction in the same state, and the answer is
    /// empty. A defect panics with a [`PerennialDefect`] payload.
    pub async fn run_caller_wire<T: CallerTransaction>(
        &self,
        call: WireCall,
        caller: &mut T,
        form: CallForm,
    ) -> WireReply {
        let meta = parse_meta(&call.meta, WIRE_META_MAXIMUM);
        let (op, args) = match meta.caller_call() {
            CallerCallMeta::Operation { op, args } => (op, args),
            CallerCallMeta::RefusedByClient(refused) => {
                self.end_call_refused_by_client(refused, caller).await;
                return reply_of_refused_by_client(self.family());
            }
        };
        let request = CallerWireRequest {
            core: self.calls(),
            args,
            area: ValueArea::new(&call.values),
            form,
        };
        let Some(name) = caller_operation_of(op) else {
            // No statement ran: the metadata names no operation.
            raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            )
        };
        let ended = output_or_panic(async {
            caller::run(name, request, &mut *caller)
                .await
                .map_err(lift_refusal)
        })
        .await;
        let result = self.end_caller_call(name.call(), ended, caller).await;
        #[cfg(test)]
        perennial_core_operations::operations_test_support::code_sets::refusal_must_be_in_the_model(
            op, &result,
        );
        reply_of(result, self.family())
    }
}
