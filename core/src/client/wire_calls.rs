//! The calls of an app from their wire form or from their typed request, and the calls
//! in the transaction of the caller: the entries that a client library uses.
//!
//! The steps of a call are in [`run`](crate::operations::wire::run).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::app_code::{self, AppCodeCall};
use crate::client::{CallForm, CallGiveUp, CallerTransaction, ClientCore};
use crate::operations::call_list::caller_operation_of;
use crate::operations::caller::failure::lift_refusal;
use crate::operations::list::{app_operation_of, AppOperation, OPERATION_SCHEMAS};
use crate::operations::wire::families::caller;
use crate::operations::wire::operation::{WireCallKind, WireCallerOperation, WireOperation};
use crate::operations::wire::read::{ShapeCause, ShapeRefused, ValueArea};
use crate::operations::wire::run::{
    build_caller_operation, parse_meta, raise_shape, read_back, reply_of,
    reply_of_refused_by_client, CallerCallMeta, CallerWireRequest, Meta, RequestOfCall, WireHost,
    WireRequest,
};
use crate::operations::wire::schema::WireEntry;
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::wire::{WireCall, WireReply, WIRE_META_MAXIMUM};
use crate::refusal::{PerennialDefect, Refusal};

/// One call of the app whose metadata the core has read, one time: a client
/// asks for its kind and then runs it ([`ClientCore::run_app_call`]).
pub struct AppCall {
    meta: Meta,
    operation: AppOperation,
    kind: WireCallKind,
    values: Vec<u8>,
}

impl AppCall {
    /// Reads the metadata of `call`.
    ///
    /// A metadata that is not a call of the app (a text that is not JSON, a
    /// member that the shape does not have, an operation that the wire does
    /// not know) raises the defect `CallShapeRefused`.
    pub fn read(call: WireCall) -> Self {
        let WireCall { meta, values } = call;
        let meta = parse_meta(&meta, WIRE_META_MAXIMUM);
        let (op, _args, _give_up) = meta.op_args_and_give_up();
        let Some(operation) = app_operation_of(op) else {
            raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            )
        };
        let schema = OPERATION_SCHEMAS
            .iter()
            .find(|schema| schema.entry == WireEntry::Client && schema.name == op);
        let kind = match schema {
            Some(schema) => schema.kind,
            None => unreachable!("every operation that the client list names has a schema"),
        };
        Self {
            meta,
            operation,
            kind,
            values,
        }
    }

    /// Whether the call changes database state, from its operation.
    pub fn kind(&self) -> WireCallKind {
        self.kind
    }
}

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
        self.run_app_call_of(call, form, CallGiveUp::AppDefault)
            .await
    }

    /// [`Self::run_app_call`] for a client that has a bound of its own
    /// (`with_give_up_after`): `of_the_client` is the bound of a call whose
    /// metadata names none.
    pub async fn run_app_call_of(
        &self,
        call: AppCall,
        form: CallForm,
        of_the_client: CallGiveUp,
    ) -> WireReply {
        let AppCall {
            meta,
            operation,
            kind: _,
            values,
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
        crate::operations::code_set_pins::refusal_must_be_in_the_model(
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
        let result = match caller_operation_of(op) {
            Some(name) => caller::run(name, request, caller).await,
            None => raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            ),
        };
        let result = result.map_err(lift_refusal);
        self.close_failed_call(&result, caller).await;
        #[cfg(test)]
        crate::operations::code_set_pins::refusal_must_be_in_the_model(op, &result);
        reply_of(result, self.family())
    }
}
