//! `run_wire` and `run_caller_wire`: the one path from metadata and value bytes
//! to a typed operation and back.
//!
//! Steps of a call, in order:
//! 1. the metadata parses (`{"op", "args"}`); a text that is not JSON, a
//!    member that the shape does not have, or a member that is missing is the
//!    defect `CallShapeRefused` with its path;
//! 2. the request of the operation reads from `args`: a value outside its v9
//!    bound is the refusal `InvalidCall` with its argument;
//! 3. the guards, the check of turned-off sends and starts and the lazy
//!    connect of the client;
//! 4. the operation builds from its request (the registry names, the value
//!    codec, the prepare step);
//! 5. the operation runs through `ClientCore::run_waiting` (or
//!    `run_caller`), so the fault seam and the allowed refusals apply;
//! 6. the answer writes as JSON plus value bytes, or the refusal writes as its
//!    record.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::broker::client_family::ClientFamily;
use crate::client::{CallForm, CallerTransaction, ClientCore};
use crate::operations::list::{caller_operation_of, client_operation_of};
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::wire::families::caller;
use crate::operations::wire::operation::{
    BuildContext, BuildFailure, WireAnswer, WireCallerOperation, WireOperation,
};
use crate::operations::wire::read::{
    ReadFailure, ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea,
};
use crate::operations::wire::refusal_record::refusal_record;
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::wire::{WireCall, WireReply, WIRE_META_MAXIMUM};
use crate::operations::CallName;
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect, Refusal,
    RefusalKind, SubjectTarget, WirePath,
};

/// What one wire call carries into an operation.
#[derive(Clone, Copy)]
pub struct WireRequest<'a> {
    pub core: &'a ClientCore,
    pub args: &'a Value,
    pub area: ValueArea<'a>,
    pub form: CallForm,
}

/// Raises the defect of metadata that has not the shape of its operation.
pub(crate) fn raise_shape(call: Option<CallName>, shape: &ShapeRefused) -> ! {
    let subject = match call {
        Some(call) => DefectSubject::Call(call),
        None => DefectSubject::Component(CoreComponent::Dispatch),
    };
    HorsiesDefect {
        subject,
        cause: DefectCause::CallShapeRefused {
            path: WirePath::new(&format!("{} ({})", shape.path, shape.cause.words())),
        },
    }
    .raise()
}

/// Reads the request of the operation of `call`.
///
/// Errors: `InvalidCall` for a value outside its bound, when the call may
/// answer it. A shape failure raises the defect.
pub(crate) fn read_request<R: ReadWire>(
    call: CallName,
    args: &Value,
    area: ValueArea<'_>,
    allowed: &[crate::refusal::RefusalCode],
) -> Result<R, Refusal> {
    let reader = Reader::root(args, area);
    match R::read(&reader) {
        Ok(read) => Ok(read),
        Err(ReadFailure::Shape(shape)) => raise_shape(Some(call), &shape),
        Err(ReadFailure::Value(refused)) => {
            let Some(field) = refused.field else {
                HorsiesDefect {
                    subject: DefectSubject::Call(call),
                    cause: DefectCause::ContractBroken {
                        what: ContractDefect::WireValueRefusedWithoutField,
                    },
                }
                .raise()
            };
            Err(refusal_at_prepare(
                call,
                SubjectTarget::NoTarget,
                Failure::refused(
                    RefusalKind::InvalidCall {
                        code: refused.code,
                        field,
                    },
                    &refused.detail,
                ),
                allowed,
            ))
        }
    }
}

/// The refusal of a build failure.
fn refusal_of_build(
    call: CallName,
    failure: BuildFailure,
    allowed: &[crate::refusal::RefusalCode],
) -> Refusal {
    match failure {
        BuildFailure::Refused(refusal) => refusal,
        BuildFailure::Failed(failure) => {
            refusal_at_prepare(call, SubjectTarget::NoTarget, failure, allowed)
        }
    }
}

/// Writes the answer `answer` as JSON and value bytes.
pub(crate) fn encode_answer<A: WriteWire>(answer: &A) -> WireAnswer {
    let mut out = WireOut::new();
    let json = answer.write(&mut out);
    WireAnswer {
        json,
        values: out.into_values(),
    }
}

/// Runs the client operation `O` for the call.
///
/// Errors: the refusal of the call. A defect panics with a [`HorsiesDefect`]
/// payload.
pub(crate) async fn run_one<O: WireOperation>(
    call: WireRequest<'_>,
) -> Result<WireAnswer, Refusal> {
    let request: O::Request = read_request(O::CALL, call.args, call.area, O::REFUSALS)?;
    let wait = O::connect_wait(&request);
    let connected = call
        .core
        .connected_for_wire(O::CALL, O::REFUSALS, call.form, wait)
        .await?;
    let (checked, ids) = call.core.wire_facts();
    let context = BuildContext {
        connected: &connected,
        checked,
        ids,
    };
    let operation = O::build(request, &context)
        .await
        .map_err(|failure| refusal_of_build(O::CALL, failure, O::REFUSALS))?;
    let answer = call.core.run_waiting(operation, call.form, wait).await?;
    Ok(encode_answer(&answer))
}

/// Runs the operation `O` in the caller's transaction `caller` for the call.
///
/// Errors: the refusal of the call. A defect panics with a [`HorsiesDefect`]
/// payload.
pub(crate) async fn run_one_caller<O: WireCallerOperation, T: CallerTransaction>(
    call: WireRequest<'_>,
    caller: &mut T,
) -> Result<WireAnswer, Refusal> {
    let request: O::Request = read_request(O::CALL, call.args, call.area, O::REFUSALS)?;
    let connected = call
        .core
        .connected_for_wire(
            O::CALL,
            O::REFUSALS,
            call.form,
            crate::client::ConnectWait::ForConnectBound,
        )
        .await?;
    let (checked, ids) = call.core.wire_facts();
    let context = BuildContext {
        connected: &connected,
        checked,
        ids,
    };
    let operation = O::build(request, &context)
        .await
        .map_err(|failure| refusal_of_build(O::CALL, failure, O::REFUSALS))?;
    let answer = call.core.run_caller(operation, caller, call.form).await?;
    Ok(encode_answer(&answer))
}

/// The members of the metadata of a call.
pub(crate) struct Meta {
    document: Value,
}

/// Parses the metadata of a call: `{"op": text, "args": object}`, at most
/// `maximum` bytes. A text above the bound or a text that is not JSON raises
/// the defect `CallShapeRefused`.
pub(crate) fn parse_meta(meta: &[u8], maximum: usize) -> Meta {
    let whole = ShapeRefused {
        path: "meta".to_owned(),
        cause: ShapeCause::NotJson,
    };
    if meta.len() > maximum {
        raise_shape(
            None,
            &ShapeRefused {
                path: "meta".to_owned(),
                cause: ShapeCause::CountAboveShape,
            },
        );
    }
    match serde_json::from_slice::<Value>(meta) {
        Ok(document) => Meta { document },
        Err(_) => raise_shape(None, &whole),
    }
}

impl Meta {
    /// The members `op` and `args`. A metadata of another shape raises the
    /// defect `CallShapeRefused`.
    pub(crate) fn op_and_args(&self) -> (&str, &Value) {
        let area = ValueArea::new(&[]);
        let root = Reader::root(&self.document, area);
        let op_args = (|| -> Result<(&str, &Value), ReadFailure> {
            root.only_members(&["op", "args"])?;
            let op = root.member("op")?;
            let text = op.text()?;
            let args = root.member("args")?;
            Ok((text, args.json()))
        })();
        match op_args {
            Ok(pair) => pair,
            Err(ReadFailure::Shape(shape)) => raise_shape(
                None,
                &ShapeRefused {
                    path: shape.path.replacen("args", "meta", 1),
                    cause: shape.cause,
                },
            ),
            Err(ReadFailure::Value(_)) => raise_shape(
                None,
                &ShapeRefused {
                    path: "meta".to_owned(),
                    cause: ShapeCause::ExpectedText,
                },
            ),
        }
    }
}

/// The reply of a call: the answer, or the refusal record in the argument
/// texts of the client family `family`.
pub(crate) fn reply_of(result: Result<WireAnswer, Refusal>, family: ClientFamily) -> WireReply {
    match result {
        Ok(answer) => WireReply::Answered {
            meta: serde_json::to_vec(&serde_json::json!({ "answer": answer.json }))
                .unwrap_or_else(|_| raise_unwritable()),
            values: answer.values,
        },
        Err(refusal) => WireReply::Refused {
            meta: serde_json::to_vec(&refusal_record(&refusal, family))
                .unwrap_or_else(|_| raise_unwritable()),
        },
    }
}

pub(crate) fn raise_unwritable() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

impl ClientCore {
    /// Runs one call of the app from its wire form: JSON metadata plus the
    /// value bytes. A refusal is a [`WireReply::Refused`]. A defect panics
    /// with a [`HorsiesDefect`] payload.
    pub async fn run_wire(&self, call: WireCall, form: CallForm) -> WireReply {
        let meta = parse_meta(&call.meta, WIRE_META_MAXIMUM);
        let (op, args) = meta.op_and_args();
        let request = WireRequest {
            core: self,
            args,
            area: ValueArea::new(&call.values),
            form,
        };
        let result = match client_operation_of(op) {
            Some(name) => name.run(request).await,
            None => raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            ),
        };
        reply_of(result, self.family())
    }

    /// Runs one call inside the caller's transaction `caller` from its wire
    /// form. A refusal is a [`WireReply::Refused`]. A defect panics with a
    /// [`HorsiesDefect`] payload.
    pub async fn run_caller_wire<T: CallerTransaction>(
        &self,
        call: WireCall,
        caller: &mut T,
        form: CallForm,
    ) -> WireReply {
        let meta = parse_meta(&call.meta, WIRE_META_MAXIMUM);
        let (op, args) = meta.op_and_args();
        let request = WireRequest {
            core: self,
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
        reply_of(result, self.family())
    }
}
