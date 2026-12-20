//! Host code registry (`AppCodeParts`) bridging TypeScript task bodies,
//! database step bodies, durable bodies, graph builders, stored value type
//! checks, child start hooks, notice handlers, and `TestRuntime` stand-ins to
//! `horsies-core` through `JsCallback`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::DateTime;
use horsies_core::catalog::BuiltInCode;
use horsies_core::client::{AttemptHandle, ClientFamily};
use horsies_core::definitions::SegmentStepLimit;
use horsies_core::events::{encode_event, AnyEvent, FeedNotice};
use horsies_core::host::step_statements::run_step_statement;
use horsies_core::host::{
    current_attempt, run_cancel_signal, run_stop_request, run_task_attempt, AppCodeParts, AppCodec,
    AsyncTaskFn, BuiltInTaskCode, ChildHookFailure, ChildStartFacts, ChildStartFuture,
    ChildStartHook, CustomCode, DatabaseStepBody, DatabaseStepBodyError, DatabaseStepFuture,
    DatabaseStepTx, DurableBody, DurableBodyFuture, DurableBodyResult, DurableContextHandle,
    EndRequested, EventHandlerRefused, EventHandlerSet, GraphBuildContext, GraphBuildUserError,
    GraphTextBuilder, GraphTextFuture, HandlerError, HostBodyEnd, NamedChildStartHook,
    OperationalCode, RawTaskResult, RegisteredTask, ResultBlocks, ReturnedFailedOutcome,
    RunStopRequest, StoredValueOwner, StoredValueTypeCheck, TaskError, TaskErrorCode,
    TaskErrorKind, TaskMetadata, TaskRegistry, TextGraphBuilder, UnhandledMaybeOutcome,
    WorkflowCode, WorkflowCodeKey, WorkflowVersionNumber,
};
use horsies_core::refusal::{BoundedText, RegisteredName};
use horsies_core::testing::{
    AsyncStandIn, AttemptView, DatabaseStepStandIn, StandInFailure, StandInResult,
};
use horsies_core::values::JsonText;
use napi::bindgen_prelude::{
    check_status, sys, BigInt, FnArgs, Function, Object, ToNapiValue, Uint8Array,
};
use napi_derive::napi;
use serde::Deserialize;
use uuid::Uuid;

use crate::attempt::{CoreAttempt, StopSlot};
use crate::call::callback::{CallbackWait, JsCallback};
use crate::durable_context::{workflow_origin_json, CoreDurableContext, CoreStepTx, StepTxMsg};
use crate::value_codec::{
    JsStoredValueTypeCheck, JsStoredValueTypeChecker, JsValueCodec, NativeCodecArg,
    NativeTypeCheckArg,
};

const TASK_BODY_QUEUE: usize = 256;
const DB_STEP_QUEUE: usize = 128;
const DURABLE_BODY_QUEUE: usize = 256;
const GRAPH_BUILDER_QUEUE: usize = 64;
const CHILD_HOOK_QUEUE: usize = 32;
const NOTICE_QUEUE: usize = 256;

/// JSON descriptor of which code registrations exist in the TypeScript app.
#[derive(Debug, Deserialize)]
pub struct CodeManifestDto {
    #[serde(default)]
    pub tasks: Vec<String>,
    #[serde(default)]
    pub database_steps: Vec<String>,
    #[serde(default)]
    pub durable_workflows: Vec<DurableWorkflowEntryDto>,
    #[serde(default)]
    pub graph_workflows: Vec<GraphWorkflowEntryDto>,
    #[serde(default)]
    pub value_types: Vec<ValueTypeOwnerDto>,
    #[serde(default)]
    pub child_start_hooks: Vec<String>,
    #[serde(default)]
    pub has_value_codec: bool,
}

#[derive(Debug, Deserialize)]
pub struct DurableWorkflowEntryDto {
    pub name: String,
    pub version: i16,
    pub max_steps_per_segment: u32,
}

#[derive(Debug, Deserialize)]
pub struct GraphWorkflowEntryDto {
    pub name: String,
    pub version: i16,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum ValueTypeOwnerDto {
    #[serde(rename = "TASK_OUTCOME")]
    TaskOutcome { owner_key: String, name: String },
    #[serde(rename = "WORKFLOW_OUTCOME")]
    WorkflowOutcome {
        owner_key: String,
        name: String,
        version: i16,
    },
    #[serde(rename = "TASK_INPUT")]
    TaskInput { owner_key: String, name: String },
    #[serde(rename = "WORKFLOW_INPUT")]
    WorkflowInput {
        owner_key: String,
        name: String,
        version: i16,
    },
}

/// Argument passed to JS for a task body or stand-in invocation (Rust -> JS only).
pub struct NativeTaskInvocation {
    pub task_name: String,
    pub attempt: CoreAttempt,
    pub input: Uint8Array,
}

impl ToNapiValue for NativeTaskInvocation {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let mut raw = std::ptr::null_mut();
        // SAFETY: `env` is the live JS thread environment from napi-rs.
        check_status!(unsafe { sys::napi_create_object(env, &mut raw) })?;
        let mut obj = Object::from_raw(env, raw);
        obj.set("taskName", val.task_name)?;
        obj.set("attempt", val.attempt)?;
        obj.set("input", val.input)?;
        Ok(raw)
    }
}

/// Argument passed to JS for a database step body or stand-in invocation (Rust -> JS only).
pub struct NativeDbStepInvocation {
    pub task_name: String,
    pub tx: CoreStepTx,
    pub input: Uint8Array,
}

impl ToNapiValue for NativeDbStepInvocation {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let mut raw = std::ptr::null_mut();
        // SAFETY: `env` is the live JS thread environment from napi-rs.
        check_status!(unsafe { sys::napi_create_object(env, &mut raw) })?;
        let mut obj = Object::from_raw(env, raw);
        obj.set("taskName", val.task_name)?;
        obj.set("tx", val.tx)?;
        obj.set("input", val.input)?;
        Ok(raw)
    }
}

/// Answer settled by JS for a task body, database step, or stand-in.
#[napi(object)]
pub struct NativeTaskAnswer {
    pub kind: String,
    pub output: Option<Uint8Array>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub error_data: Option<Uint8Array>,
    pub message: Option<String>,
    /// The call and the outcome class of a kind `UNHANDLED_MAYBE_OUTCOME`. The core builds the code
    /// and the message. Absent for every other kind.
    pub call: Option<String>,
    pub outcome: Option<String>,
    pub reason_code: Option<String>,
}

/// Argument passed to JS for a durable function wake-up (Rust -> JS only).
pub struct NativeDurableInvocation {
    pub workflow_name: String,
    pub version: i32,
    pub context: CoreDurableContext,
}

impl ToNapiValue for NativeDurableInvocation {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let mut raw = std::ptr::null_mut();
        // SAFETY: `env` is the live JS thread environment from napi-rs.
        check_status!(unsafe { sys::napi_create_object(env, &mut raw) })?;
        let mut obj = Object::from_raw(env, raw);
        obj.set("workflowName", val.workflow_name)?;
        obj.set("version", val.version)?;
        obj.set("context", val.context)?;
        Ok(raw)
    }
}

/// Answer settled by JS for a durable function wake-up.
#[napi(object)]
pub struct NativeDurableAnswer {
    pub kind: String,
    pub output: Option<Uint8Array>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub error_data: Option<Uint8Array>,
    pub carry: Option<Uint8Array>,
    pub target_version: Option<i32>,
    pub command_id: Option<String>,
    pub error_type: Option<String>,
    pub message: Option<String>,
    /// The call and the outcome class of a kind `UNHANDLED_MAYBE_OUTCOME`. The core builds the code
    /// and the message. Absent for every other kind.
    pub call: Option<String>,
    pub outcome: Option<String>,
    pub reason_code: Option<String>,
}

/// Argument passed to JS for a graph builder invocation.
#[napi(object)]
pub struct NativeGraphInvocation {
    pub workflow_name: String,
    pub version: i32,
    pub input: Uint8Array,
    pub origin_json: String,
    pub root_origin_json: String,
}

/// Answer settled by JS for a graph builder invocation.
#[napi(object)]
pub struct NativeGraphAnswer {
    pub ok: bool,
    pub blueprint_json: Option<String>,
    pub error_type: Option<String>,
    pub message: Option<String>,
}

/// Argument passed to JS for a child start hook invocation.
#[napi(object)]
pub struct NativeChildHookInvocation {
    pub hook_name: String,
    pub process_kind: String,
}

/// Answer settled by JS for a child start hook invocation.
#[napi(object)]
pub struct NativeChildHookAnswer {
    pub ok: bool,
    pub cause: Option<String>,
}

/// Argument passed to JS for a feed notice handler.
#[napi(object)]
pub struct NativeNoticeInvocation {
    pub handler_name: String,
    pub event_json: String,
}

/// Answer settled by JS for a feed notice handler.
#[napi(object)]
pub struct NativeNoticeAnswer {
    pub ok: bool,
    pub message: Option<String>,
}

/// Registered JS dispatchers shared across all tasks, workflows, hooks, and codecs.
pub struct RegisteredHostCallbacks {
    pub task_body: Option<Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer, TASK_BODY_QUEUE>>>,
    pub db_step_body:
        Option<Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer, DB_STEP_QUEUE>>>,
    pub durable_body:
        Option<Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer, DURABLE_BODY_QUEUE>>>,
    pub graph_builder:
        Option<Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer, GRAPH_BUILDER_QUEUE>>>,
    pub child_start_hook:
        Option<Arc<JsCallback<NativeChildHookInvocation, NativeChildHookAnswer, CHILD_HOOK_QUEUE>>>,
    pub value_codec: Option<Arc<JsValueCodec>>,
    pub type_checker: Option<Arc<JsStoredValueTypeChecker>>,
}

/// N-API callback bundle passed from JS when creating a client, test runtime, or child.
#[napi(object)]
pub struct NativeHostCallbacks<'env> {
    #[napi(ts_type = "(callId: bigint, arg: NativeTaskInvocation) => void")]
    pub task_body: Option<Function<'env, FnArgs<(BigInt, NativeTaskInvocation)>, ()>>,
    #[napi(ts_type = "(callId: bigint, arg: NativeDbStepInvocation) => void")]
    pub db_step_body: Option<Function<'env, FnArgs<(BigInt, NativeDbStepInvocation)>, ()>>,
    #[napi(ts_type = "(callId: bigint, arg: NativeDurableInvocation) => void")]
    pub durable_body: Option<Function<'env, FnArgs<(BigInt, NativeDurableInvocation)>, ()>>,
    pub graph_builder: Option<Function<'env, FnArgs<(BigInt, NativeGraphInvocation)>, ()>>,
    pub child_start_hook: Option<Function<'env, FnArgs<(BigInt, NativeChildHookInvocation)>, ()>>,
    pub value_codec: Option<Function<'env, FnArgs<(BigInt, NativeCodecArg)>, ()>>,
    pub type_check: Option<Function<'env, FnArgs<(BigInt, NativeTypeCheckArg)>, ()>>,
}

impl RegisteredHostCallbacks {
    pub fn from_napi(cb: Option<NativeHostCallbacks<'_>>) -> napi::Result<Self> {
        let Some(cb) = cb else {
            return Ok(Self {
                task_body: None,
                db_step_body: None,
                durable_body: None,
                graph_builder: None,
                child_start_hook: None,
                value_codec: None,
                type_checker: None,
            });
        };
        Ok(Self {
            task_body: cb
                .task_body
                .as_ref()
                .map(JsCallback::register)
                .transpose()?
                .map(Arc::new),
            db_step_body: cb
                .db_step_body
                .as_ref()
                .map(JsCallback::register)
                .transpose()?
                .map(Arc::new),
            durable_body: cb
                .durable_body
                .as_ref()
                .map(JsCallback::register)
                .transpose()?
                .map(Arc::new),
            graph_builder: cb
                .graph_builder
                .as_ref()
                .map(JsCallback::register)
                .transpose()?
                .map(Arc::new),
            child_start_hook: cb
                .child_start_hook
                .as_ref()
                .map(JsCallback::register)
                .transpose()?
                .map(Arc::new),
            value_codec: cb
                .value_codec
                .as_ref()
                .map(JsValueCodec::register)
                .transpose()?,
            type_checker: cb
                .type_check
                .as_ref()
                .map(JsStoredValueTypeChecker::register)
                .transpose()?,
        })
    }
}

/// Build `AppCodeParts` from a JSON code manifest and registered JS dispatchers.
pub fn build_app_code_parts(
    manifest_json: &str,
    callbacks: &RegisteredHostCallbacks,
) -> Result<AppCodeParts, String> {
    let dto: CodeManifestDto = serde_json::from_str(manifest_json)
        .map_err(|err| format!("invalid code manifest JSON: {err}"))?;

    let mut tasks = TaskRegistry::new();
    for name in dto.tasks {
        let dispatcher = callbacks
            .task_body
            .as_ref()
            .ok_or_else(|| format!("task {name:?} registered without taskBody callback"))?;
        let task_fn = Arc::new(JsAsyncTask {
            task_name: name.clone(),
            dispatcher: Arc::clone(dispatcher),
        });
        tasks
            .register(
                name,
                RegisteredTask::Async {
                    task: task_fn,
                    metadata: TaskMetadata::default(),
                },
            )
            .map_err(|err| err.to_string())?;
    }

    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    for name in dto.database_steps {
        let dispatcher = callbacks.db_step_body.as_ref().ok_or_else(|| {
            format!("database step {name:?} registered without dbStepBody callback")
        })?;
        let reg_name = RegisteredName::new(name.clone()).map_err(|e| e.to_string())?;
        let _prev = database_steps.insert(
            reg_name,
            Arc::new(JsDatabaseStepBody {
                task_name: name,
                dispatcher: Arc::clone(dispatcher),
            }),
        );
    }

    let workflows = build_workflow_code(
        &dto.durable_workflows,
        &dto.graph_workflows,
        callbacks.durable_body.as_ref(),
        callbacks.graph_builder.as_ref(),
    )?;

    let mut value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>> =
        BTreeMap::new();
    if !dto.value_types.is_empty() {
        let checker = callbacks
            .type_checker
            .as_ref()
            .ok_or_else(|| "value_types registered without typeCheck callback".to_owned())?;
        for entry in dto.value_types {
            let (owner, owner_key) = convert_value_type_owner(entry)?;
            let _prev = value_types.insert(
                owner,
                JsStoredValueTypeCheck::new(owner_key, Arc::clone(checker)),
            );
        }
    }

    let child_start_hooks =
        build_child_start_hooks(&dto.child_start_hooks, callbacks.child_start_hook.as_ref())?;

    let codec = match (dto.has_value_codec, callbacks.value_codec.as_ref()) {
        (true, Some(codec)) => {
            AppCodec::Codec(Arc::clone(codec) as Arc<dyn horsies_core::values::ValueCodec>)
        }
        (true, None) => {
            return Err(
                "has_value_codec is true but no valueCodec callback was provided".to_owned(),
            )
        }
        (false, _) => AppCodec::PlainValues,
    };

    Ok(AppCodeParts {
        tasks,
        database_steps,
        workflows,
        codec,
        value_types,
        child_start: child_start_hooks,
    })
}

/// Build a `ChildStartHook` from hook names and the shared JS dispatcher.
pub fn build_child_start_hooks(
    hook_names: &[String],
    hook_cb: Option<
        &Arc<JsCallback<NativeChildHookInvocation, NativeChildHookAnswer, CHILD_HOOK_QUEUE>>,
    >,
) -> Result<ChildStartHook, String> {
    if hook_names.is_empty() {
        return Ok(ChildStartHook::NoHook);
    }
    let dispatcher = hook_cb
        .ok_or_else(|| "child_start_hooks registered without childStartHook callback".to_owned())?;
    let mut hooks = Vec::with_capacity(hook_names.len());
    for name in hook_names {
        let hook_name = name.clone();
        let cb = Arc::clone(dispatcher);
        hooks.push(NamedChildStartHook {
            name: name.clone(),
            start: Box::new(move |facts: ChildStartFacts| -> ChildStartFuture {
                let process_kind = match facts {
                    ChildStartFacts::Isolated => "ISOLATED",
                    ChildStartFacts::SharedAsync { .. } => "SHARED_ASYNC",
                    ChildStartFacts::SharedThread { .. } => "SHARED_THREAD",
                    ChildStartFacts::Handler => "HANDLER",
                };
                let inv = NativeChildHookInvocation {
                    hook_name,
                    process_kind: process_kind.to_owned(),
                };
                Box::pin(async move {
                    match cb.call(inv, CallbackWait::NoBound).await {
                        Ok(ans) if ans.ok => Ok(()),
                        Ok(ans) => Err(ChildHookFailure {
                            cause: ans
                                .cause
                                .unwrap_or_else(|| "child start hook failed".to_owned()),
                        }),
                        Err(failure) => Err(ChildHookFailure {
                            cause: format!("child start hook callback failed: {failure:?}"),
                        }),
                    }
                })
            }),
        });
    }
    Ok(ChildStartHook::Run(hooks))
}

pub fn build_workflow_code(
    durable_entries: &[DurableWorkflowEntryDto],
    graph_entries: &[GraphWorkflowEntryDto],
    durable_cb: Option<
        &Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer, DURABLE_BODY_QUEUE>>,
    >,
    graph_cb: Option<
        &Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer, GRAPH_BUILDER_QUEUE>>,
    >,
) -> Result<WorkflowCode, String> {
    let mut workflows = WorkflowCode::new();
    for entry in durable_entries {
        let dispatcher = durable_cb.ok_or_else(|| {
            format!(
                "durable workflow {} v{} registered without durableBody callback",
                entry.name, entry.version
            )
        })?;
        let key = WorkflowCodeKey {
            name: RegisteredName::new(entry.name.clone()).map_err(|e| e.to_string())?,
            version: WorkflowVersionNumber::new(entry.version).map_err(|e| e.to_string())?,
        };
        let limit =
            SegmentStepLimit::new(entry.max_steps_per_segment).map_err(|e| e.to_string())?;
        workflows
            .register_durable(
                key,
                limit,
                Arc::new(JsDurableBody {
                    workflow_name: entry.name.clone(),
                    version: entry.version,
                    dispatcher: Arc::clone(dispatcher),
                }),
            )
            .map_err(|e| e.to_string())?;
    }
    for entry in graph_entries {
        let dispatcher = graph_cb.ok_or_else(|| {
            format!(
                "graph workflow {} v{} registered without graphBuilder callback",
                entry.name, entry.version
            )
        })?;
        let key = WorkflowCodeKey {
            name: RegisteredName::new(entry.name.clone()).map_err(|e| e.to_string())?,
            version: WorkflowVersionNumber::new(entry.version).map_err(|e| e.to_string())?,
        };
        let builder = Arc::new(TextGraphBuilder(JsGraphTextBuilder {
            dispatcher: Arc::clone(dispatcher),
        }));
        workflows
            .register_graph(&key, builder)
            .map_err(|e| e.to_string())?;
    }
    Ok(workflows)
}

fn convert_value_type_owner(dto: ValueTypeOwnerDto) -> Result<(StoredValueOwner, String), String> {
    match dto {
        ValueTypeOwnerDto::TaskOutcome { owner_key, name } => Ok((
            StoredValueOwner::TaskOutcome(RegisteredName::new(name).map_err(|e| e.to_string())?),
            owner_key,
        )),
        ValueTypeOwnerDto::WorkflowOutcome {
            owner_key,
            name,
            version,
        } => Ok((
            StoredValueOwner::WorkflowOutcome {
                name: RegisteredName::new(name).map_err(|e| e.to_string())?,
                version: WorkflowVersionNumber::new(version).map_err(|e| e.to_string())?,
            },
            owner_key,
        )),
        ValueTypeOwnerDto::TaskInput { owner_key, name } => Ok((
            StoredValueOwner::TaskInput(RegisteredName::new(name).map_err(|e| e.to_string())?),
            owner_key,
        )),
        ValueTypeOwnerDto::WorkflowInput {
            owner_key,
            name,
            version,
        } => Ok((
            StoredValueOwner::WorkflowInput {
                name: RegisteredName::new(name).map_err(|e| e.to_string())?,
                version: WorkflowVersionNumber::new(version).map_err(|e| e.to_string())?,
            },
            owner_key,
        )),
    }
}

/// Register one JS notice handler on an `EventHandlerSet`.
pub fn add_js_notice_handler(
    set: &mut EventHandlerSet,
    name: String,
    callback: Arc<JsCallback<NativeNoticeInvocation, NativeNoticeAnswer, NOTICE_QUEUE>>,
) -> Result<(), EventHandlerRefused> {
    let handler_name = name.clone();
    set.add_blocking::<FeedNotice>(name, move |notice: FeedNotice| {
        let encoded = encode_event(&AnyEvent::FeedNotice(notice))
            .map_err(|err| HandlerError::new(format!("failed to encode feed notice: {err}")))?;
        let event_json = serde_json::to_string(&encoded)
            .map_err(|err| HandlerError::new(format!("failed to serialize feed notice: {err}")))?;
        match callback.call_sync(NativeNoticeInvocation {
            handler_name: handler_name.clone(),
            event_json,
        }) {
            Ok(ans) if ans.ok => Ok(()),
            Ok(ans) => Err(HandlerError::new(
                ans.message
                    .unwrap_or_else(|| "notice handler failed".to_owned()),
            )),
            Err(failure) => Err(HandlerError::new(format!(
                "notice handler callback failed: {failure:?}"
            ))),
        }
    })
}

/// Build a `TestRuntime` async stand-in backed by a JS callback.
pub fn make_async_stand_in(
    task_name: String,
    callback: Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer, TASK_BODY_QUEUE>>,
) -> AsyncStandIn {
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let cb = Arc::clone(&callback);
        let name = task_name.clone();
        Box::pin(async move {
            let input = view.input.clone();
            let attempt = CoreAttempt::from_test_view(&view, handle);
            let inv = NativeTaskInvocation {
                task_name: name,
                attempt,
                input: Uint8Array::new(input),
            };
            match cb.call(inv, CallbackWait::NoBound).await {
                Ok(ans) => decode_stand_in_answer(ans),
                Err(failure) => stand_in_unhandled(&format!("stand-in failed: {failure:?}")),
            }
        })
    })
}

/// Build a `TestRuntime` database-step stand-in backed by a JS callback.
pub fn make_db_step_stand_in(
    task_name: String,
    callback: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer, DB_STEP_QUEUE>>,
) -> DatabaseStepStandIn {
    Arc::new(JsDatabaseStepBody {
        task_name,
        dispatcher: callback,
    })
}

struct JsAsyncTask {
    task_name: String,
    dispatcher: Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer, TASK_BODY_QUEUE>>,
}

impl AsyncTaskFn for JsAsyncTask {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move {
            let Ok(attempt_handle) = current_attempt() else {
                return task_unhandled("no AttemptHandle in task scope");
            };
            let scope = run_task_attempt().ok();
            let cancel_signal = run_cancel_signal().ok();
            let stop_slot = StopSlot::default();
            let attempt = CoreAttempt::from_scope(
                attempt_handle,
                self.task_name.clone(),
                scope,
                cancel_signal.clone(),
                stop_slot.clone(),
            );
            let inv = NativeTaskInvocation {
                task_name: self.task_name.clone(),
                attempt,
                input: Uint8Array::new(input),
            };
            let mut body_fut = Box::pin(self.dispatcher.call(inv, CallbackWait::NoBound));
            let outcome = match cancel_signal {
                Some(sig) => {
                    tokio::select! {
                        res = &mut body_fut => res,
                        () = sig.cancelled() => {
                            if let RunStopRequest::Requested { cause, requested_at } = run_stop_request() {
                                stop_slot.record(cause, requested_at.timestamp_micros());
                            }
                            body_fut.await
                        }
                    }
                }
                None => body_fut.await,
            };
            match outcome {
                Ok(ans) => decode_raw_task_answer(ans),
                Err(failure) => task_unhandled(&format!("task callback failed: {failure:?}")),
            }
        })
    }
}

struct JsDatabaseStepBody {
    task_name: String,
    dispatcher: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer, DB_STEP_QUEUE>>,
}

impl DatabaseStepBody for JsDatabaseStepBody {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        run_js_db_step(
            self.task_name.clone(),
            Arc::clone(&self.dispatcher),
            tx,
            plain_input,
        )
    }
}

fn run_js_db_step<'a, 'tx>(
    task_name: String,
    dispatcher: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer, DB_STEP_QUEUE>>,
    mut tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
) -> DatabaseStepFuture<'a> {
    Box::pin(async move {
        let (step_tx, mut stmt_rx) = CoreStepTx::pair();
        let inv = NativeDbStepInvocation {
            task_name,
            tx: step_tx,
            input: Uint8Array::new(plain_input),
        };
        let mut host_fut = Box::pin(dispatcher.call(inv, CallbackWait::NoBound));
        let raw_outcome = loop {
            tokio::select! {
                biased;
                done = &mut host_fut => break done,
                msg = stmt_rx.recv() => match msg {
                    Some(StepTxMsg::Statement { statement, reply }) => {
                        let outcome = Box::pin(run_step_statement(&mut tx, &statement)).await;
                        let _ignored = reply.send(outcome);
                    }
                    Some(StepTxMsg::CallerWire { call, reply }) => {
                        let wire_reply =
                            Box::pin(tx.run_caller_wire(call, ClientFamily::TypeScript)).await;
                        let _ignored = reply.send(wire_reply);
                    }
                    None => break host_fut.await,
                }
            }
        };
        match raw_outcome {
            Ok(ans) => decode_db_step_answer(ans),
            Err(failure) => Err(DatabaseStepBodyError::Unhandled(format!(
                "database step callback failed: {failure:?}"
            ))),
        }
    })
}

struct JsDurableBody {
    workflow_name: String,
    version: i16,
    dispatcher: Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer, DURABLE_BODY_QUEUE>>,
}

impl DurableBody for JsDurableBody {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let workflow_name = self.workflow_name.clone();
        let version = i32::from(self.version);
        let dispatcher = Arc::clone(&self.dispatcher);
        Box::pin(async move {
            let ctx = CoreDurableContext::new(context.clone());
            let inv = NativeDurableInvocation {
                workflow_name,
                version,
                context: ctx,
            };
            let end = match dispatcher.call(inv, CallbackWait::NoBound).await {
                Ok(ans) => decode_durable_answer(ans),
                Err(failure) => HostBodyEnd::Raised {
                    error_type: BoundedText::new("Error"),
                    message: BoundedText::new(&format!("durable callback failed: {failure:?}")),
                },
            };
            context.settle_body_end(end).await
        })
    }
}

struct JsGraphTextBuilder {
    dispatcher: Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer, GRAPH_BUILDER_QUEUE>>,
}

impl GraphTextBuilder for JsGraphTextBuilder {
    fn build_text<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        let workflow_name = ctx.workflow_name.clone();
        let version = i32::from(ctx.version);
        let input = ctx.plain_input.clone().unwrap_or_default();
        let origin_json = workflow_origin_json(&ctx.origin);
        let root_origin_json = workflow_origin_json(&ctx.root_origin);
        let dispatcher = Arc::clone(&self.dispatcher);
        Box::pin(async move {
            let inv = NativeGraphInvocation {
                workflow_name,
                version,
                input: Uint8Array::new(input),
                origin_json,
                root_origin_json,
            };
            match dispatcher.call(inv, CallbackWait::NoBound).await {
                Ok(ans) if ans.ok => ans.blueprint_json.ok_or_else(|| {
                    GraphBuildUserError::new("graph builder returned ok without blueprintJson")
                }),
                Ok(ans) => {
                    Err(GraphBuildUserError::new(ans.message.unwrap_or_else(|| {
                        "graph builder threw an error".to_owned()
                    })))
                }
                Err(failure) => Err(GraphBuildUserError::new(format!(
                    "graph builder callback failed: {failure:?}"
                ))),
            }
        })
    }
}

/// A body outcome the core ends. This bridge parses a Maybe the body never looked at
/// and a returned failed outcome.
enum BodyOutcomeEnd {
    MaybeNeverLookedAt(UnhandledMaybeOutcome),
    Returned(ReturnedFailedOutcome),
}

impl BodyOutcomeEnd {
    fn code(&self) -> BuiltInCode {
        match self {
            Self::MaybeNeverLookedAt(_) => BuiltInCode::UnhandledMaybeOutcome,
            Self::Returned(_) => BuiltInCode::FailedOutcomeReturned,
        }
    }

    fn message(&self) -> String {
        match self {
            Self::MaybeNeverLookedAt(end) => end.message(),
            Self::Returned(end) => end.message(),
        }
    }

    fn error_data(&self) -> Option<Vec<u8>> {
        match self {
            Self::MaybeNeverLookedAt(_) => None,
            Self::Returned(end) => end.error_data().map(|bytes| bytes.to_vec()),
        }
    }

    fn into_task_error(self) -> TaskError {
        match self {
            Self::MaybeNeverLookedAt(end) => end.into_task_error(),
            Self::Returned(end) => end.into_task_error(),
        }
    }

    fn into_body_result(self) -> DurableBodyResult {
        match self {
            Self::MaybeNeverLookedAt(end) => end.into_body_result(),
            Self::Returned(end) => end.into_body_result(),
        }
    }
}

fn returned_failed_outcome_end(
    call: Option<String>,
    outcome: Option<String>,
    reason_code: Option<String>,
    error_data: Option<Vec<u8>>,
) -> Result<BodyOutcomeEnd, String> {
    let end = ReturnedFailedOutcome::new(
        call.as_deref().unwrap_or(""),
        outcome.as_deref().unwrap_or(""),
        reason_code.as_deref().unwrap_or(""),
    )
    .map_err(|refused| refused.to_string())?;
    let end = match error_data {
        Some(bytes) => end
            .with_error_data(bytes)
            .map_err(|refused| refused.to_string())?,
        None => end,
    };
    Ok(BodyOutcomeEnd::Returned(end))
}

/// The Maybe outcome the body never looked at. An empty name or a name over the bound is the
/// refusal text. The core builds the code and the message from a name it accepts.
fn maybe_outcome_end(
    call: Option<String>,
    outcome: Option<String>,
) -> Result<BodyOutcomeEnd, String> {
    UnhandledMaybeOutcome::new(
        call.as_deref().unwrap_or(""),
        outcome.as_deref().unwrap_or(""),
    )
    .map(BodyOutcomeEnd::MaybeNeverLookedAt)
    .map_err(|refused| refused.to_string())
}

fn decode_raw_task_answer(ans: NativeTaskAnswer) -> RawTaskResult {
    match ans.kind.as_str() {
        "OK" => match ans.output {
            Some(bytes) => RawTaskResult::Ok(ResultBlocks::from_vec(bytes.to_vec())),
            None => task_unhandled("task runner OK missing output"),
        },
        "DECLARED_ERROR" => {
            let code = ans.error_code.unwrap_or_default();
            let data = ans
                .error_data
                .and_then(|b| String::from_utf8(b.to_vec()).ok())
                .and_then(|s| JsonText::parse(&s).ok());
            if let Some(built_in) = BuiltInCode::from_str_code(&code) {
                return body_built_in_end(built_in, ans.error_message);
            }
            match CustomCode::parse(code) {
                Ok(custom) => RawTaskResult::Err(TaskError {
                    exception: None,
                    error_code: TaskErrorCode::Custom(custom),
                    data,
                    message: ans.error_message,
                    kind: TaskErrorKind::Plain,
                }),
                Err(refused) => task_unhandled(&format!("invalid custom error code: {refused}")),
            }
        }
        "UNHANDLED" => task_unhandled(
            ans.message
                .as_deref()
                .unwrap_or("unhandled exception in task body"),
        ),
        "UNHANDLED_MAYBE_OUTCOME" => match maybe_outcome_end(ans.call, ans.outcome) {
            Ok(end) => RawTaskResult::Err(end.into_task_error()),
            Err(refused) => task_unhandled(&refused),
        },
        "FAILED_OUTCOME_RETURNED" => match returned_failed_outcome_end(
            ans.call,
            ans.outcome,
            ans.reason_code,
            ans.error_data.map(|b| b.to_vec()),
        ) {
            Ok(end) => RawTaskResult::Err(end.into_task_error()),
            Err(refused) => task_unhandled(&refused),
        },
        other => task_unhandled(&format!("unknown task answer kind {other:?}")),
    }
}

fn decode_stand_in_answer(ans: NativeTaskAnswer) -> StandInResult {
    match ans.kind.as_str() {
        "OK" => match ans.output {
            Some(bytes) => StandInResult::Completed(bytes.to_vec()),
            None => stand_in_unhandled("stand-in OK missing output"),
        },
        "DECLARED_ERROR" => StandInResult::Failed(StandInFailure {
            error_code: ans.error_code.unwrap_or_default(),
            error_message: ans.error_message,
            error_data: ans.error_data.map(|b| b.to_vec()),
        }),
        "UNHANDLED" => stand_in_unhandled(
            ans.message
                .as_deref()
                .unwrap_or("unhandled exception in stand-in"),
        ),
        "UNHANDLED_MAYBE_OUTCOME" => match maybe_outcome_end(ans.call, ans.outcome) {
            Ok(end) => StandInResult::Failed(StandInFailure {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data(),
            }),
            Err(refused) => stand_in_unhandled(&refused),
        },
        "FAILED_OUTCOME_RETURNED" => match returned_failed_outcome_end(
            ans.call,
            ans.outcome,
            ans.reason_code,
            ans.error_data.map(|b| b.to_vec()),
        ) {
            Ok(end) => StandInResult::Failed(StandInFailure {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data(),
            }),
            Err(refused) => stand_in_unhandled(&refused),
        },
        other => stand_in_unhandled(&format!("unknown stand-in answer kind {other:?}")),
    }
}

fn decode_db_step_answer(ans: NativeTaskAnswer) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match ans.kind.as_str() {
        "OK" => ans.output.map(|b| b.to_vec()).ok_or_else(|| {
            DatabaseStepBodyError::Unhandled("database step OK missing output".to_owned())
        }),
        "DECLARED_ERROR" => Err(DatabaseStepBodyError::Declared {
            error_code: ans.error_code.unwrap_or_default(),
            error_message: ans.error_message,
            error_data: ans.error_data.map(|b| b.to_vec()),
        }),
        "UNHANDLED" => Err(DatabaseStepBodyError::Unhandled(
            ans.message
                .unwrap_or_else(|| "unhandled exception in database step".to_owned()),
        )),
        "UNHANDLED_MAYBE_OUTCOME" => match maybe_outcome_end(ans.call, ans.outcome) {
            Ok(end) => Err(DatabaseStepBodyError::Declared {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data(),
            }),
            Err(refused) => Err(DatabaseStepBodyError::Unhandled(refused)),
        },
        "FAILED_OUTCOME_RETURNED" => match returned_failed_outcome_end(
            ans.call,
            ans.outcome,
            ans.reason_code,
            ans.error_data.map(|b| b.to_vec()),
        ) {
            Ok(end) => Err(DatabaseStepBodyError::Declared {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data(),
            }),
            Err(refused) => Err(DatabaseStepBodyError::Unhandled(refused)),
        },
        other => Err(DatabaseStepBodyError::Unhandled(format!(
            "unknown database step answer kind {other:?}"
        ))),
    }
}

fn decode_durable_answer(ans: NativeDurableAnswer) -> HostBodyEnd {
    match ans.kind.as_str() {
        "SUSPENDED" => HostBodyEnd::Suspended,
        "RAISED" => HostBodyEnd::Raised {
            error_type: BoundedText::new(ans.error_type.as_deref().unwrap_or("Error")),
            message: BoundedText::new(ans.message.as_deref().unwrap_or("")),
        },
        "COMPLETED" => HostBodyEnd::Returned(DurableBodyResult::Completed(
            ans.output.map(|b| b.to_vec()).unwrap_or_default(),
        )),
        "FAILED" => HostBodyEnd::Returned(DurableBodyResult::Failed {
            error_code: ans.error_code.unwrap_or_default(),
            error_message: ans.error_message,
            error_data: ans.error_data.map(|b| b.to_vec()),
        }),
        "NEW_SEGMENT" => HostBodyEnd::Returned(DurableBodyResult::NewSegment {
            carry_bytes: ans.carry.map(|b| b.to_vec()).unwrap_or_default(),
            target_version: ans.target_version.and_then(|v| i16::try_from(v).ok()),
        }),
        "UNHANDLED_MAYBE_OUTCOME" => match maybe_outcome_end(ans.call, ans.outcome) {
            Ok(end) => HostBodyEnd::Returned(end.into_body_result()),
            Err(refused) => HostBodyEnd::Raised {
                error_type: BoundedText::new("Error"),
                message: BoundedText::new(&refused),
            },
        },
        "FAILED_OUTCOME_RETURNED" => match returned_failed_outcome_end(
            ans.call,
            ans.outcome,
            ans.reason_code,
            ans.error_data.map(|b| b.to_vec()),
        ) {
            Ok(end) => HostBodyEnd::Returned(end.into_body_result()),
            Err(refused) => HostBodyEnd::Raised {
                error_type: BoundedText::new("Error"),
                message: BoundedText::new(&refused),
            },
        },
        "YIELD" => HostBodyEnd::Returned(DurableBodyResult::Yield),
        "CANCELLED_BY_END_REQUEST" => {
            let cmd_str = ans.command_id.unwrap_or_default();
            match Uuid::parse_str(&cmd_str) {
                Ok(command_id) => {
                    let cancelled = EndRequested {
                        requested_at: DateTime::UNIX_EPOCH,
                        window_ends_at: DateTime::UNIX_EPOCH,
                        command_id,
                        reason: String::new(),
                    }
                    .end_run_cancelled();
                    HostBodyEnd::Returned(DurableBodyResult::CancelledByEndRequest(cancelled))
                }
                Err(err) => HostBodyEnd::Raised {
                    error_type: BoundedText::new("Error"),
                    message: BoundedText::new(&format!("invalid commandId: {err}")),
                },
            }
        }
        other => HostBodyEnd::Raised {
            error_type: BoundedText::new("Error"),
            message: BoundedText::new(&format!("unknown durable answer kind {other:?}")),
        },
    }
}

/// The end of a body that names a built-in code in its `DECLARED_ERROR` answer: the core decides it
/// (`task_body_built_in_end`). The client's own encoder always names the message of such an end; none is a
/// client defect.
fn body_built_in_end(code: BuiltInCode, message: Option<String>) -> RawTaskResult {
    let message = message.unwrap_or_else(|| {
        panic!(
            "client defect: the body end {} names no message",
            code.as_str()
        )
    });
    horsies_core::host::task_body_built_in_end(code, message)
}

fn task_unhandled(message: &str) -> RawTaskResult {
    RawTaskResult::Err(TaskError {
        exception: None,
        error_code: TaskErrorCode::BuiltIn(BuiltInTaskCode::Operational(
            OperationalCode::UnhandledException,
        )),
        data: None,
        message: Some(message.to_owned()),
        kind: TaskErrorKind::Plain,
    })
}

fn stand_in_unhandled(message: &str) -> StandInResult {
    StandInResult::Failed(StandInFailure {
        error_code: "UNHANDLED_EXCEPTION".to_owned(),
        error_message: Some(message.to_owned()),
        error_data: None,
    })
}
