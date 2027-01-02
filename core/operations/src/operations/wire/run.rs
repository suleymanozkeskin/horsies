//! `run_wire` and `run_caller_wire`: the one path from metadata and value bytes
//! to a typed operation and back.
//!
//! Steps of a call, in order:
//! 1. the metadata parses (`{"op", "args"}`); a text that is not JSON, a
//!    member that the shape does not have, or a member that is missing is the
//!    defect `CallShapeRefused` with its path;
//! 2. the request of the operation reads from `args`: a value outside its v9
//!    bound is the refusal `InvalidCall` with its argument;
//! 3. the guards and the check of turned-off sends and starts;
//! 4. the lazy connect of the client, then the operation builds from its
//!    request (the registry names, the value codec, the prepare step);
//! 5. the operation runs, so the fault seam and the allowed refusals apply;
//! 6. the answer writes as JSON plus value bytes, or the refusal writes as its
//!    record.
//!
//! A call of the app takes the steps 3 to 5 in `ClientCore::run_call`: the
//! steps 4 and 5 run inside `give_up_after`, and a transient refusal of the
//! step 4 runs it again. A call of an attempt and a call in the caller's
//! transaction take each step once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::client_calls::attempt::{AttemptAppFacts, AttemptHandle};
use crate::client_calls::call_form::CallForm;
use crate::client_calls::calls::app_call::{BuildOfCall, CallTerms, OperationSource};
use crate::client_calls::calls::ClientCalls;
use crate::client_calls::connect_stage::ConnectWait;
use crate::client_calls::give_up::{CallGiveUp, GiveUpAfter};
use crate::operations::call_list::{app_operation_of, AppOperation};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::step_call::StepCall;
use crate::operations::operation::EarlierCall;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::repair::beside_earlier_call;
use crate::operations::wire::families::caller::database::resolve_database;
use crate::operations::wire::operation::{
    BuildContext, BuildFailure, DefaultsFrom, ReachedFrom, WireAnswer, WireCallKind,
    WireCallerOperation, WireOperation,
};
use crate::operations::wire::refusal_read::call_name_at;
use crate::operations::wire::refusal_record::refusal_record;
use crate::operations::wire::{WireCall, WireReply, WIRE_META_MAXIMUM};
use crate::operations::{CallCopy, CallName};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::refusal::{
    BatchIndex, BatchItemCause, CallField, ContractDefect, CoreComponent, DefectCause,
    DefectSubject, Failure, PerennialDefect, Refusal, RefusalKind, SubjectTarget, WirePath,
};
use perennial_core_model::wire::read::{
    ReadFailure, ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea, ValueRefused,
};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::history::rerun::caller::CallerTransaction;

/// Who makes a wire call, and so how it connects, builds and runs.
#[derive(Clone, Copy)]
pub enum WireHost<'a> {
    /// The app: the call runs on the pools of the client.
    App(&'a ClientCalls),
    /// The body of an attempt: the call runs on the connection of the attempt,
    /// with the fence of the attempt as its origin, and builds from the facts
    /// of the client that serves the worker.
    Attempt {
        handle: &'a AttemptHandle,
        facts: &'a AttemptAppFacts,
    },
}

impl<'a> WireHost<'a> {
    /// Whether the operation `O` may be called by this host: an attempt calls
    /// the operations that `attempt.app` offers, and no other.
    fn admits<O: WireOperation>(self) -> bool {
        match self {
            WireHost::App(_) => true,
            WireHost::Attempt { .. } => matches!(O::REACHED_FROM, ReachedFrom::AppAndAttempt),
        }
    }

    /// What the build of a call of this host on `connected` reads.
    fn build_context(self, connected: &'a Connected) -> BuildContext<'a> {
        match self {
            WireHost::App(core) => core.build_context(connected),
            WireHost::Attempt { handle, facts } => {
                facts.build_context(handle.here().origin, connected)
            }
        }
    }
}

/// What one wire call carries into an operation.
#[derive(Clone, Copy)]
pub struct WireRequest<'a> {
    pub host: WireHost<'a>,
    pub args: &'a Value,
    pub area: ValueArea<'a>,
    pub form: CallForm,
    /// The bound that the call names for itself. An attempt's call has none.
    pub give_up: CallGiveUp,
}

/// What one wire call in the caller's transaction carries into an operation.
#[derive(Clone, Copy)]
pub struct CallerWireRequest<'a> {
    pub core: &'a ClientCalls,
    pub args: &'a Value,
    pub area: ValueArea<'a>,
    pub form: CallForm,
}

/// Raises the defect of metadata that has not the shape of its operation.
pub fn raise_shape(call: Option<CallName>, shape: &ShapeRefused) -> ! {
    let subject = match call {
        Some(call) => DefectSubject::Call(call),
        None => DefectSubject::Component(CoreComponent::Dispatch),
    };
    PerennialDefect {
        subject,
        cause: DefectCause::CallShapeRefused {
            path: WirePath::new(&format!("{} ({})", shape.path, shape.cause.words())),
        },
    }
    .raise()
}

/// Reads the request of the operation of `call`.
///
/// Errors: `InvalidCall` for a value outside its bound, or `BatchItemRefused`
/// for such a value of a batch item, when the call may answer it. A shape
/// failure raises the defect.
pub fn read_request<R: ReadWire>(
    call: CallName,
    target: SubjectTarget,
    args: &Value,
    area: ValueArea<'_>,
    allowed: &[perennial_core_model::refusal::RefusalCode],
) -> Result<R, Refusal> {
    let reader = Reader::root(args, area);
    match R::read(&reader) {
        Ok(read) => Ok(read),
        Err(ReadFailure::Shape(shape)) => raise_shape(Some(call), &shape),
        Err(ReadFailure::Value(refused)) => {
            let Some(field) = refused.field else {
                PerennialDefect {
                    subject: DefectSubject::Call(call),
                    cause: DefectCause::ContractBroken {
                        what: ContractDefect::WireValueRefusedWithoutField,
                    },
                }
                .raise()
            };
            Err(refusal_at_prepare(
                call,
                target,
                Failure::refused(value_refusal(call, &refused, field), &refused.detail),
                allowed,
            ))
        }
    }
}

/// The refusal of the value `refused` of the argument `field`: of the batch
/// item that holds it, or of the call. The lists of a request are its batch
/// items, and the reader bounds their count, so an index that no batch has is
/// a defect.
fn value_refusal(call: CallName, refused: &ValueRefused, field: CallField) -> RefusalKind {
    let code = refused.code;
    let Some(index) = refused.item else {
        return RefusalKind::InvalidCall { code, field };
    };
    let Ok(item) = BatchIndex::new(index) else {
        PerennialDefect {
            subject: DefectSubject::Call(call),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::BatchItemIndexOutOfRange,
            },
        }
        .raise()
    };
    RefusalKind::BatchItemRefused {
        item,
        cause: BatchItemCause::InvalidCall { code, field },
    }
}

/// The refusal of a build failure.
pub fn refusal_of_build(
    call: CallName,
    target: SubjectTarget,
    failure: BuildFailure,
    allowed: &[perennial_core_model::refusal::RefusalCode],
) -> Refusal {
    match failure {
        BuildFailure::Refused(refusal) => refusal,
        BuildFailure::Failed(failure) => refusal_at_prepare(call, target, failure, allowed),
    }
}

/// Writes the answer `answer` as JSON and value bytes.
pub fn encode_answer<A: WriteWire>(answer: &A) -> WireAnswer {
    let mut out = WireOut::new();
    let json = answer.write(&mut out);
    WireAnswer {
        json,
        values: out.into_values(),
    }
}

/// A client that has the most calls in flight that it may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullCallQueue {
    /// What holds the calls: the bound counts for it.
    pub holder: CallHolder,
    /// The most calls that the holder may have in flight.
    pub limit: usize,
}

/// What the bound on the calls in flight of a client counts for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallHolder {
    /// One event loop of the process (the Python client).
    EventLoop,
    /// The whole process (the TypeScript client).
    Process,
}

impl FullCallQueue {
    /// The failure `CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED`, with the bound in
    /// its detail.
    pub fn failure(self) -> Failure {
        let holder = match self.holder {
            CallHolder::EventLoop => "event loop",
            CallHolder::Process => "process",
        };
        Failure::refused(
            RefusalKind::Transient(
                perennial_core_model::catalog::TransientCode::ClientCallsInFlightLimitReached,
            ),
            &format!(
                "this {holder} has {} calls in flight, the most that it may have; the call was \
                 not sent",
                self.limit
            ),
        )
    }
}

/// What becomes of a call that meets a full queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OnFullQueue {
    /// The call does not start; this is its refusal.
    Refused(WireReply),
    /// The call starts past the bound: it has no refusal for a full queue.
    Starts,
}

/// Why a call is refused with no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsentCause {
    /// Its values are together above [`STORED_VALUE_MAXIMUM`].
    ValuesTooLarge,
    /// The client may have no more calls in flight.
    CallQueueFull(FullCallQueue),
}

/// The refusal of a call of the operation `O` that does not run because of
/// `cause`. Reads no database.
///
/// A call whose request names a lost call did not look for it, so a full queue
/// says nothing about that call: the refusal is `OutcomeUnknown` with the text of
/// the lost call, as for a database that does not answer.
///
/// A shape failure raises the defect.
pub(crate) fn refuse_without_run<O: WireOperation>(
    args: &Value,
    values: &[u8],
    cause: UnsentCause,
) -> Refusal {
    match cause {
        UnsentCause::ValuesTooLarge => refuse_large_values::<O>(args, values),
        UnsentCause::CallQueueFull(full) => {
            let area = ValueArea::new(values);
            let read: Result<O::Request, Refusal> =
                read_request(O::CALL, SubjectTarget::NoTarget, args, area, O::REFUSALS);
            match read {
                Err(refusal) => refusal,
                Ok(request) => {
                    let target = O::target_of(&request);
                    let refusal = refusal_at_prepare(O::CALL, target, full.failure(), O::REFUSALS);
                    beside_earlier_call(refusal, &O::earlier_call_of(&request))
                }
            }
        }
    }
}

/// The refusal of a call of the operation `O` with the request `args`, whose
/// values `values` are together above [`STORED_VALUE_MAXIMUM`], the largest
/// limit of a stored value that a cluster sets: the refusal that a run of the
/// call ends with. Nothing runs, and no value is copied.
///
/// - A batch is refused with `BATCH_TOO_LARGE`; its values are not read.
/// - Another call has a value above that maximum, and the reader of its request
///   refuses it with its argument. A call that the reader takes holds a batch
///   (a repeated one), and gets the refusal of a batch.
///
/// A shape failure raises the defect.
fn refuse_large_values<O: WireOperation>(args: &Value, values: &[u8]) -> Refusal {
    let is_batch = O::CALL == CallName::SendBatch || O::CALL == CallName::StartBatch;
    let target = SubjectTarget::NoTarget;
    let area = ValueArea::new(values);
    let read = match is_batch {
        true => Ok(()),
        false => {
            read_request::<O::Request>(O::CALL, target.clone(), args, area, O::REFUSALS).map(drop)
        }
    };
    match read {
        Err(refusal) => refusal,
        Ok(()) => {
            let detail = format!(
                "the values of the batch are {} bytes together; no cluster stores more than \
                 {STORED_VALUE_MAXIMUM} bytes of them",
                values.len()
            );
            let failure = Failure::refused(
                RefusalKind::Deploy(perennial_core_model::catalog::DeployCode::BatchTooLarge),
                &detail,
            );
            refusal_at_prepare(O::CALL, target, failure, O::REFUSALS)
        }
    }
}

/// Runs the client operation `O` for the call.
///
/// Errors: the refusal of the call. A defect panics with a [`PerennialDefect`]
/// payload.
pub(crate) async fn run_one<O: WireOperation>(
    call: WireRequest<'_>,
) -> Result<WireAnswer, Refusal> {
    if !call.host.admits::<O>() {
        raise_shape(
            None,
            &ShapeRefused {
                path: "meta.op".to_owned(),
                cause: ShapeCause::VariantUnknown,
            },
        );
    }
    let answer = match call.host {
        WireHost::App(core) => {
            let source = RequestOfCall::<O>::read(SubjectTarget::NoTarget, call.args, call.area)?;
            let terms = source.terms(call.form, call.give_up);
            core.run_call(source, terms).await?
        }
        WireHost::Attempt { handle, facts } => {
            let request: O::Request = read_request(
                O::CALL,
                SubjectTarget::NoTarget,
                call.args,
                call.area,
                O::REFUSALS,
            )?;
            run_as_attempt::<O>(handle, facts, request).await?
        }
    };
    Ok(encode_answer(&answer))
}

/// Runs the operation `O` of `request` as the attempt of `handle`: the check of
/// turned-off sends and starts of `facts`, the build on the connection of the
/// attempt, and one try.
///
/// The build reads the options that the call leaves out from the registry. An
/// attempt makes one try and cannot build again, and the one statement that
/// compares remembered options does not serve a send that has a sender run.
///
/// Errors: the refusal of the step that ended the call. A defect panics with a
/// [`PerennialDefect`] payload.
async fn run_as_attempt<O: WireOperation>(
    handle: &AttemptHandle,
    facts: &AttemptAppFacts,
    request: O::Request,
) -> Result<O::Answer, Refusal> {
    let target = O::target_of(&request);
    facts.admitted_subject(O::CALL, target.clone())?;
    let connected = handle.here().connected;
    let host = (
        WireHost::Attempt { handle, facts },
        DefaultsFrom::TheRegistry,
    );
    let operation = build_operation::<O>(host, connected, request, target).await?;
    operation.run_in_attempt(handle).await
}

/// Builds the operation `O` on `connected` from a request that passed the
/// reader: the registry names, the value codec, the prepare step. It writes
/// nothing. The options that the call leaves out come from `defaults`.
///
/// Errors: the refusal of the build, for the call of `O` on `target`. A defect
/// panics with a [`PerennialDefect`] payload.
async fn build_operation<O: WireOperation>(
    (host, defaults): (WireHost<'_>, DefaultsFrom),
    connected: &Connected,
    request: O::Request,
    target: SubjectTarget,
) -> Result<O, Refusal> {
    let context = host.build_context(connected).taking_defaults_from(defaults);
    O::build(request, &context)
        .await
        .map_err(|failure| refusal_of_build(O::CALL, target, failure, O::REFUSALS))
}

/// The request that the next build of a call takes.
enum NextRequest<R> {
    /// The request that the reader gave. The first build takes it.
    Given(R),
    /// A build took the request, so the reader reads it again.
    ReadAgain,
}

/// The request of a call of the app in its wire form: the source of the
/// operation `O`.
pub struct RequestOfCall<'a, O: WireOperation> {
    next: NextRequest<O::Request>,
    args: &'a Value,
    area: ValueArea<'a>,
    target: SubjectTarget,
    earlier: EarlierCall,
    wait: ConnectWait,
}

impl<'a, O: WireOperation> RequestOfCall<'a, O> {
    /// Reads the request from `args` and the values `area`.
    ///
    /// Errors: `InvalidCall` for a value outside its bound, for the call on
    /// `refused_target`. A shape failure raises the defect.
    pub fn read(
        refused_target: SubjectTarget,
        args: &'a Value,
        area: ValueArea<'a>,
    ) -> Result<Self, Refusal> {
        let request: O::Request = read_request(O::CALL, refused_target, args, area, O::REFUSALS)?;
        Ok(Self {
            target: O::target_of(&request),
            earlier: O::earlier_call_of(&request),
            wait: O::connect_wait(&request),
            next: NextRequest::Given(request),
            args,
            area,
        })
    }

    /// The terms of the first copy of the call: it waits for a connect as its
    /// request says.
    pub fn terms(&self, form: CallForm, give_up: CallGiveUp) -> CallTerms {
        CallTerms {
            form,
            wait: self.wait,
            give_up,
            copy: CallCopy::First,
        }
    }

    /// The request for the next build.
    ///
    /// Errors: as [`RequestOfCall::read`]. The reader took the same request
    /// before, so a later read gives it again.
    fn take_request(&mut self) -> Result<O::Request, Refusal> {
        match std::mem::replace(&mut self.next, NextRequest::ReadAgain) {
            NextRequest::Given(request) => Ok(request),
            NextRequest::ReadAgain => read_request(
                O::CALL,
                self.target.clone(),
                self.args,
                self.area,
                O::REFUSALS,
            ),
        }
    }
}

impl<O: WireOperation> OperationSource for RequestOfCall<'_, O> {
    type Operation = O;

    fn target(&self) -> SubjectTarget {
        self.target.clone()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.earlier.clone()
    }

    fn build_into<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        connected: &'a Connected,
        defaults: DefaultsFrom,
        operation: &'a mut Option<O>,
    ) -> BuildOfCall<'a> {
        let target = self.target.clone();
        let request = self.take_request();
        Box::pin(async move {
            let host = (WireHost::App(core), defaults);
            *operation = Some(build_operation::<O>(host, connected, request?, target).await?);
            Ok(())
        })
    }
}

/// The request `request` after the reader of the wire: it is written to its
/// wire form and read back, so every bound of a wire call applies to a typed
/// call too. A user value was checked when it was made ([`perennial_core_model::wire::scalars::UserJson`]):
/// the request shares its bytes, and they are not read again.
///
/// Errors: `InvalidCall` with the argument of the first value outside its
/// bound. A shape failure is a defect of the writer of the request.
pub fn read_back<R: ReadWire + WriteWire>(
    call: CallName,
    target: SubjectTarget,
    allowed: &[perennial_core_model::refusal::RefusalCode],
    request: &R,
) -> Result<R, Refusal> {
    let mut out = WireOut::read_back();
    let args = request.write(&mut out);
    let (values, kept) = out.into_kept();
    read_request(
        call,
        target,
        &args,
        ValueArea::of_kept(&values, &kept),
        allowed,
    )
}

/// Runs the operation `O` for the wire call `step` of a database step.
///
/// Errors: the refusal of the call. A defect panics with a [`PerennialDefect`]
/// payload.
pub(crate) async fn run_one_in_database_step<O: WireCallerOperation>(
    args: &Value,
    area: ValueArea<'_>,
    step: StepCall<'_, '_>,
) -> Result<WireAnswer, Refusal> {
    let request: O::Request =
        read_request(O::CALL, SubjectTarget::NoTarget, args, area, O::REFUSALS)?;
    let answer = O::run_in_database_step(request, step).await?;
    Ok(encode_answer(&answer))
}

/// Runs the operation `O` in the caller's transaction `caller` for the call.
///
/// Errors: the refusal of the call. A defect panics with a [`PerennialDefect`]
/// payload.
pub(crate) async fn run_one_caller<O: WireCallerOperation, T: CallerTransaction>(
    call: CallerWireRequest<'_>,
    caller: &mut T,
) -> Result<WireAnswer, Refusal> {
    let request: O::Request = read_request(
        O::CALL,
        SubjectTarget::NoTarget,
        call.args,
        call.area,
        O::REFUSALS,
    )?;
    let operation = build_caller_operation::<O>(call.core, request, call.form).await?;
    let answer = call
        .core
        .run_caller_leaving_transaction(operation, caller, call.form)
        .await?;
    Ok(encode_answer(&answer))
}

/// Builds the operation `O` in the caller's transaction from a request that
/// passed the reader: the guards, the check of turned-off sends and starts,
/// the lazy connect of `core`, then the build.
///
/// Errors: the refusal of those steps or of the build. A defect panics with
/// a [`PerennialDefect`] payload.
pub async fn build_caller_operation<O: WireCallerOperation>(
    core: &ClientCalls,
    request: O::Request,
    form: CallForm,
) -> Result<O, Refusal> {
    let target = O::target_of(&request);
    let needs_connection = match resolve_database(core.settings(), O::caller_database(&request)) {
        Ok(resolved) => matches!(resolved.database, CallerDatabase::Engine),
        Err(_) => false,
    };
    let connected = if needs_connection {
        core.connected_for_wire(
            O::CALL,
            target.clone(),
            O::REFUSALS,
            form,
            ConnectWait::ForConnectBound,
        )
        .await?
    } else {
        let _subject = core.guarded_subject(O::CALL, target.clone(), form)?;
        core.detached_connected()
    };
    let context = core.build_context(&connected);
    O::build(request, &context)
        .await
        .map_err(|failure| refusal_of_build(O::CALL, target, failure, O::REFUSALS))
}

/// The wire call of the request `request` of the operation `O`: the writer
/// that is the inverse of the reader that [`ClientCore::run_wire`] uses. A
/// client that runs `O` over a wire (the typed Rust client in a task child)
/// writes its call with it.
pub fn wire_call_of<O: WireOperation>(request: &O::Request) -> WireCall {
    let mut out = WireOut::new();
    let args = request.write(&mut out);
    let Ok(meta) = serde_json::to_vec(&serde_json::json!({ "op": O::NAME, "args": args })) else {
        raise_unwritable()
    };
    WireCall {
        meta,
        values: out.into_values(),
    }
}

/// One call of the app whose metadata the core has read, one time: a client
/// asks for its kind and then runs it
/// ([`ClientCore::run_app_call`](perennial_core::client::ClientCore::run_app_call)).
pub struct AppCall {
    pub meta: Meta,
    pub operation: AppOperation,
    pub values: Vec<u8>,
    kind: WireCallKind,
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
        let Some((operation, kind)) = app_operation_of(op) else {
            raise_shape(
                None,
                &ShapeRefused {
                    path: "meta.op".to_owned(),
                    cause: ShapeCause::VariantUnknown,
                },
            )
        };
        Self {
            meta,
            operation,
            values,
            kind,
        }
    }

    /// Whether the call changes database state, from its operation.
    pub fn kind(&self) -> WireCallKind {
        self.kind
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// The calls of [`parse_meta`] on this thread, for the test that counts them.
    pub static META_PARSES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// The members of the metadata of a call.
pub struct Meta {
    document: Value,
}

/// Parses the metadata of a call: `{"op": text, "args": object}`, at most
/// `maximum` bytes. A text above the bound or a text that is not JSON raises
/// the defect `CallShapeRefused`.
pub fn parse_meta(meta: &[u8], maximum: usize) -> Meta {
    #[cfg(any(test, feature = "test-support"))]
    META_PARSES.with(|parses| parses.set(parses.get() + 1));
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

/// The member of the metadata of an app call that names the bound of the
/// call, in whole microseconds.
const GIVE_UP_AFTER_MEMBER: &str = "give_up_after";

/// The one member of the metadata of a call in a caller's transaction that the
/// client refused itself: the name of the call.
const REFUSED_BY_CLIENT_MEMBER: &str = "refused_by_client";

/// The metadata of one wire call in a caller's transaction, or in the
/// transaction of a database step.
pub enum CallerCallMeta<'a> {
    /// `{"op": text, "args": object}`: the operation to run.
    Operation { op: &'a str, args: &'a Value },
    /// `{"refused_by_client": call name}`: the client refused this call before
    /// it reached the core, for an argument that has no wire form. No
    /// operation runs; the transaction can only roll back, as after a refusal
    /// of the core.
    RefusedByClient(CallName),
}

impl Meta {
    /// The operation that the metadata names, or the call that the client
    /// refused itself. A metadata of another shape raises the defect
    /// `CallShapeRefused`.
    pub fn caller_call(&self) -> CallerCallMeta<'_> {
        match self.document.get(REFUSED_BY_CLIENT_MEMBER) {
            Some(_call) => self.read_shape(&[REFUSED_BY_CLIENT_MEMBER], |root| {
                call_name_at(&root.member(REFUSED_BY_CLIENT_MEMBER)?)
                    .map(CallerCallMeta::RefusedByClient)
            }),
            None => {
                let (op, args) = self.op_and_args();
                CallerCallMeta::Operation { op, args }
            }
        }
    }

    /// The members `op` and `args`. A metadata of another shape raises the
    /// defect `CallShapeRefused`.
    pub fn op_and_args(&self) -> (&str, &Value) {
        let (op, args) = self.read_shape(&["op", "args"], |root| {
            let op = root.member("op")?;
            let text = op.text()?;
            let args = root.member("args")?;
            Ok((text, args.json()))
        });
        (op, args)
    }

    /// The members `op` and `args`, and the bound that the call names for
    /// itself (`give_up_after`, whole microseconds; missing or `null`: the
    /// bound of the app). A metadata of another shape raises the defect
    /// `CallShapeRefused`.
    pub fn op_args_and_give_up(&self) -> (&str, &Value, CallGiveUp) {
        let (op, args, give_up) = self.read_shape(&["op", "args", GIVE_UP_AFTER_MEMBER], |root| {
            let op = root.member("op")?;
            let text = op.text()?;
            let args = root.member("args")?;
            let give_up = match root.optional_member(GIVE_UP_AFTER_MEMBER)? {
                None => CallGiveUp::AppDefault,
                Some(member) => match member.length_micros()? {
                    Ok(micros) => CallGiveUp::Own(GiveUpAfter::from_micros(micros)),
                    Err(_negative) => return Err(member.shape(ShapeCause::IntegerOutsideWireRange)),
                },
            };
            Ok((text, args.json(), give_up))
        });
        (op, args, give_up)
    }

    /// Reads the members that `known` lists with `read`. A shape that does
    /// not fit raises the defect `CallShapeRefused`.
    fn read_shape<'a, T>(
        &'a self,
        known: &[&str],
        read: impl FnOnce(&Reader<'a>) -> Result<T, ReadFailure>,
    ) -> T {
        let area = ValueArea::new(&[]);
        let root = Reader::root(&self.document, area);
        let read_all = || -> Result<T, ReadFailure> {
            root.only_members(known)?;
            read(&root)
        };
        match read_all() {
            Ok(read) => read,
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
pub fn reply_of(result: Result<WireAnswer, Refusal>, family: ClientFamily) -> WireReply {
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

/// The reply to a call that the client refused itself: the transaction can
/// only roll back now. The answer is an empty object.
pub fn reply_of_refused_by_client(family: ClientFamily) -> WireReply {
    let nothing = WireAnswer {
        json: Value::Object(serde_json::Map::new()),
        values: Vec::new(),
    };
    reply_of(Ok(nothing), family)
}

pub(crate) fn raise_unwritable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}
