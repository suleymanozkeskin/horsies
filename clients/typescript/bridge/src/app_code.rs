//! Host code registry (`AppCodeParts`) bridging TypeScript task bodies,
//! database step bodies, durable bodies, graph builders, stored value type
//! checks, child start hooks, notice handlers, and `TestRuntime` stand-ins to
//! `perennial-core` through `JsCallback`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use napi::bindgen_prelude::{BigInt, FnArgs, Function, Uint8Array};
use napi_derive::napi;
use perennial_core::catalog::BuiltInCode;
use perennial_core::client::{AttemptHandle, ClientFamily};
use perennial_core::events::{encode_event, AnyEvent, FeedNotice};
use perennial_core::host::step_statements::run_step_statement;
use perennial_core::host::{
    current_attempt, end_path_latch, refused_return, returned_step_output,
    returned_workflow_output, run_cancel_signal, run_task_attempt, AppCodeParts, AppCodec,
    AsyncBodyStart, AsyncTaskFn, BlockingTaskFn, BuiltInTaskCode, ChildHookFailure,
    ChildStartFacts, ChildStartFuture, ChildStartHook, ClientEnd, CodeRegistrationRefused,
    CustomCode, DatabaseStepBody, DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx,
    DurableBody, DurableBodyFuture, DurableBodyResult, DurableContextHandle, EndAboveStoredMaximum,
    EndRunCancelled, EventHandlerRefused, EventHandlerSet, GraphBuildContext, GraphBuildUserError,
    GraphInputUnreadable, GraphTextBuilder, GraphTextFailure, GraphTextFuture, HandlerError,
    HostBodyEnd, HostSeat, NamedChildStartHook, OperationalCode, RawTaskResult, RegisteredTask,
    ResultBlocks, ReturnedFailedOutcome, StoredValueOwner, StoredValueTypeCheck, TaskError,
    TaskErrorCode, TaskErrorKind, TaskMetadata, TaskRegistrationRefused, TaskRegistry,
    TextGraphBuilder, UnhandledFailedOutcome, UnhandledMaybeOutcome, UnreadableRecord,
    WorkflowCode, WorkflowCodeKey,
};
use perennial_core::refusal::{BoundedText, RegisteredName};
use perennial_core::testing::{
    AsyncStandIn, AttemptView, DatabaseStepStandIn, StandInFailure, StandInResult,
};
use perennial_core::values::JsonText;
use serde::Deserialize;
use uuid::Uuid;

use crate::attempt::CoreAttempt;
use crate::call::callback::{CallbackWait, JsCallback};
use crate::child::host_seats::{return_seat, take_seat, SeatStarter};
use crate::child::loop_watch::LoopOccupant;
use crate::declared_number::{code_key_version, WideNumber};
use crate::durable_context::{workflow_origin_json, CoreDurableContext, CoreStepTx, StepTxMsg};
use crate::run_work::{body_answer, client_end_of_callback, step_body_answer};
use crate::value_codec::{
    JsStoredValueTypeCheck, JsStoredValueTypeChecker, JsValueCodec, NativeCodecArg,
    NativeTypeCheckArg,
};
use crate::values::js_bytes::JsBytes;

/// JSON descriptor of which code registrations exist in the TypeScript app.
#[derive(Debug, Deserialize)]
pub struct CodeManifestDto {
    #[serde(default)]
    pub tasks: Vec<String>,
    /// The task names whose execution kind is `SHARED_THREAD`: the core runs their bodies on blocking threads (the
    /// thread seats of a shared child), and the package runs each body in a worker-thread seat.
    #[serde(default)]
    pub blocking_tasks: Vec<String>,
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

/// A durable body of the app; its version is read wide.
#[derive(Debug, Deserialize)]
pub struct DurableWorkflowEntryDto {
    pub name: String,
    pub version: WideNumber,
}

/// A graph builder of the app; its version is read wide.
#[derive(Debug, Deserialize)]
pub struct GraphWorkflowEntryDto {
    pub name: String,
    pub version: WideNumber,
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
        version: WideNumber,
    },
    #[serde(rename = "TASK_INPUT")]
    TaskInput { owner_key: String, name: String },
    #[serde(rename = "WORKFLOW_INPUT")]
    WorkflowInput {
        owner_key: String,
        name: String,
        version: WideNumber,
    },
    #[serde(rename = "DURABLE_STEP_OUTCOME")]
    DurableStepOutcome {
        owner_key: String,
        name: String,
        version: WideNumber,
        step: String,
    },
}

/// The place of a body in its process: whose code it is on the event loop, and the token of its work
/// (`run_work::body_answer`), under which the package registers the timers that the body leaves.
#[napi(object, object_from_js = false)]
pub struct NativeBodyPlace {
    pub occupant: LoopOccupant,
    /// None for a body that is no work of a run or of a wake-up: a body on a thread seat, and the stand-in of a queued
    /// task.
    pub run_work_token: Option<BigInt>,
}

/// Argument passed to JS for a task body or stand-in invocation (Rust -> JS only).
#[napi(object, object_from_js = false)]
pub struct NativeTaskInvocation {
    pub task_name: String,
    pub attempt: CoreAttempt,
    pub input: Uint8Array,
    pub place: NativeBodyPlace,
}

/// Argument passed to JS for a database step body or stand-in invocation (Rust -> JS only).
#[napi(object, object_from_js = false)]
pub struct NativeDbStepInvocation {
    pub task_name: String,
    pub tx: CoreStepTx,
    pub input: Uint8Array,
    pub place: NativeBodyPlace,
}

/// Answer settled by JS for a task body, database step, or stand-in.
#[napi(object, object_to_js = false)]
pub struct NativeTaskAnswer {
    pub kind: String,
    #[napi(ts_type = "Uint8Array")]
    pub output: Option<JsBytes>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    #[napi(ts_type = "Uint8Array")]
    pub error_data: Option<JsBytes>,
    pub message: Option<String>,
    /// The call and the outcome kind of a kind `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`
    /// or `FAILED_OUTCOME_RETURNED`. The core builds the code and the message. Absent for every
    /// other kind.
    pub call: Option<String>,
    pub outcome: Option<String>,
    /// The reason code of the returned outcome of a kind `FAILED_OUTCOME_RETURNED`. Absent for every
    /// other kind.
    pub reason_code: Option<String>,
}

/// Argument passed to JS for a durable function wake-up (Rust -> JS only).
#[napi(object, object_from_js = false)]
pub struct NativeDurableInvocation {
    pub workflow_name: String,
    pub version: i32,
    pub context: CoreDurableContext,
    pub place: NativeBodyPlace,
}

/// Answer settled by JS for a durable function wake-up.
#[napi(object, object_to_js = false)]
pub struct NativeDurableAnswer {
    pub kind: String,
    #[napi(ts_type = "Uint8Array")]
    pub output: Option<JsBytes>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    #[napi(ts_type = "Uint8Array")]
    pub error_data: Option<JsBytes>,
    #[napi(ts_type = "Uint8Array")]
    pub carry: Option<JsBytes>,
    pub target_version: Option<i32>,
    pub command_id: Option<String>,
    pub error_type: Option<String>,
    pub message: Option<String>,
    /// The call and the outcome kind of a kind `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`
    /// or `FAILED_OUTCOME_RETURNED`. The core builds the code and the message. Absent for every
    /// other kind.
    pub call: Option<String>,
    pub outcome: Option<String>,
    /// The reason code of the returned outcome of a kind `FAILED_OUTCOME_RETURNED`. Absent for every
    /// other kind.
    pub reason_code: Option<String>,
    /// The record of a kind `RECORD_UNREADABLE`, the declared type and the decode cause.
    pub record: Option<String>,
    pub declared_type: Option<String>,
    pub cause: Option<String>,
}

/// Argument passed to JS for a graph builder invocation.
#[napi(object, object_from_js = false)]
pub struct NativeGraphInvocation {
    pub workflow_name: String,
    pub version: i32,
    pub input: Uint8Array,
    pub origin_json: String,
    pub root_origin_json: String,
    pub place: NativeBodyPlace,
}

/// Answer settled by JS for a graph builder invocation: a kind `BLUEPRINT` with the blueprint text, a kind `RAISED`
/// with the message of the error, or a kind `INPUT_UNREADABLE` with the declared type and the decode cause.
#[napi(object)]
pub struct NativeGraphAnswer {
    pub kind: String,
    pub blueprint_json: Option<String>,
    pub message: Option<String>,
    pub declared_type: Option<String>,
    pub cause: Option<String>,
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
    pub task_body: Option<Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer>>>,
    pub db_step_body: Option<Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer>>>,
    pub durable_body: Option<Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer>>>,
    pub graph_builder: Option<Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer>>>,
    pub child_start_hook: Option<Arc<JsCallback<NativeChildHookInvocation, NativeChildHookAnswer>>>,
    /// Starts one worker-thread seat. None where thread tasks run without seats (the test runtime).
    pub start_seat: Option<Arc<SeatStarter>>,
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
    pub start_seat: Option<Function<'env, FnArgs<(BigInt, ())>, ()>>,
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
                start_seat: None,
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
            start_seat: cb
                .start_seat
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

/// The task bodies of a code manifest: a task named in `blocking_names` (the
/// execution kind `SHARED_THREAD`) is a blocking body that the core runs on a
/// blocking thread, every other task an async body.
///
/// A name that the registry refuses registers no body, and the check refuses
/// its declaration once: an empty name (`NAME_INVALID`), and each name after
/// the first of a repeated name (`TASK_NAME_REPEATED`), whose first body is
/// kept.
///
/// Errors: a task with no `taskBody` callback (a defect of the package).
fn build_task_registry(
    names: Vec<String>,
    blocking_names: &[String],
    dispatcher: Option<&Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer>>>,
    seat_starter: Option<&Arc<SeatStarter>>,
) -> Result<TaskRegistry, String> {
    let blocking: BTreeSet<&str> = blocking_names.iter().map(String::as_str).collect();
    let mut tasks = TaskRegistry::new();
    for name in names {
        let dispatcher = dispatcher
            .ok_or_else(|| format!("task {name:?} registered without taskBody callback"))?;
        let registered = if blocking.contains(name.as_str()) {
            RegisteredTask::Blocking {
                task: Arc::new(JsBlockingTask {
                    task_name: name.clone(),
                    dispatcher: Arc::clone(dispatcher),
                    seat_starter: seat_starter.map(Arc::clone),
                }),
                metadata: TaskMetadata::default(),
            }
        } else {
            RegisteredTask::Async {
                task: Arc::new(JsAsyncTask {
                    task_name: name.clone(),
                    dispatcher: Arc::clone(dispatcher),
                }),
                metadata: TaskMetadata::default(),
            }
        };
        match tasks.register(name, registered) {
            Ok(())
            | Err(
                TaskRegistrationRefused::NameEmpty | TaskRegistrationRefused::NameRegistered { .. },
            ) => {}
        }
    }
    Ok(tasks)
}

/// The database step bodies of a code manifest.
///
/// A name that the registry refuses (empty, or above the bound of a
/// registered name) registers no body, and the check refuses its declaration
/// (`NAME_INVALID`); of a repeated name, the first body is kept and the check
/// refuses the repeat (`TASK_NAME_REPEATED`).
///
/// Errors: a database step with no `dbStepBody` callback (a defect of the
/// package).
fn build_database_steps(
    names: Vec<String>,
    dispatcher: Option<&Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer>>>,
) -> Result<BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>, String> {
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    for name in names {
        let dispatcher = dispatcher.ok_or_else(|| {
            format!("database step {name:?} registered without dbStepBody callback")
        })?;
        let Ok(registered) = RegisteredName::new(name.clone()) else {
            continue;
        };
        let _first = database_steps.entry(registered).or_insert_with(|| {
            Arc::new(JsDatabaseStepBody {
                task_name: name,
                dispatcher: Arc::clone(dispatcher),
            })
        });
    }
    Ok(database_steps)
}

/// Build `AppCodeParts` from a JSON code manifest and registered JS dispatchers.
///
/// A name, a version or a segment limit that the code registry cannot hold
/// registers no code: the check refuses the declaration that holds it, once
/// (see [`build_task_registry`], [`build_database_steps`],
/// [`build_workflow_code`]).
pub fn build_app_code_parts(
    manifest_json: &str,
    callbacks: &RegisteredHostCallbacks,
) -> Result<AppCodeParts, String> {
    let dto: CodeManifestDto = serde_json::from_str(manifest_json)
        .map_err(|err| format!("invalid code manifest JSON: {err}"))?;

    build_app_code_parts_from_dto(dto, callbacks)
}

/// Build `AppCodeParts` from a parsed `CodeManifestDto`: a caller that parsed the manifest already parses it no second
/// time.
pub fn build_app_code_parts_from_dto(
    dto: CodeManifestDto,
    callbacks: &RegisteredHostCallbacks,
) -> Result<AppCodeParts, String> {
    let tasks = build_task_registry(
        dto.tasks,
        &dto.blocking_tasks,
        callbacks.task_body.as_ref(),
        callbacks.start_seat.as_ref(),
    )?;
    let database_steps = build_database_steps(dto.database_steps, callbacks.db_step_body.as_ref())?;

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
            let Some((owner, owner_key)) = convert_value_type_owner(entry) else {
                continue;
            };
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
            AppCodec::Codec(Arc::clone(codec) as Arc<dyn perennial_core::values::ValueCodec>)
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
    hook_cb: Option<&Arc<JsCallback<NativeChildHookInvocation, NativeChildHookAnswer>>>,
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

/// The key of the code of a workflow version with its name borrowed: the rules of [`workflow_code_key`], and no copy
/// of the name. `None`: the name or the version is outside the code key.
pub fn borrowed_workflow_code_key<'a>(
    name: &'a str,
    version: &WideNumber,
) -> Option<(&'a str, perennial_core::host::WorkflowVersionNumber)> {
    RegisteredName::check(name).ok()?;
    Some((name, code_key_version(&version.0)?))
}

/// The key of the code of a workflow version, or none when the code key
/// cannot hold its name (empty, or above the bound of a registered name) or
/// its version (outside 1 to 32,767). Pure.
pub fn workflow_code_key(name: &str, version: &WideNumber) -> Option<WorkflowCodeKey> {
    Some(WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).ok()?,
        version: code_key_version(&version.0)?,
    })
}

/// The workflow code of the durable bodies and graph builders of a code
/// manifest.
///
/// No entry is refused here: the check owns the declaration of each version.
/// - A name or a version that the code key cannot hold
///   ([`workflow_code_key`]) registers no code: the check refuses the
///   declaration of that version (`NAME_INVALID`, `VALUE_OUT_OF_BOUND`), and
///   with no code under it no second problem names it.
/// - A durable body with a segment limit outside its bound registers no code:
///   the check refuses the limit of that version (`VALUE_OUT_OF_BOUND`), and
///   does not report the body that the registry cannot hold.
/// - A version listed twice keeps the code of its first entry: the check
///   refuses the repeat (`WORKFLOW_VERSION_LISTED_TWICE`).
///
/// Errors: a body or builder with no callback (a defect of the package).
pub fn build_workflow_code(
    durable_entries: &[DurableWorkflowEntryDto],
    graph_entries: &[GraphWorkflowEntryDto],
    durable_cb: Option<&Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer>>>,
    graph_cb: Option<&Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer>>>,
) -> Result<WorkflowCode, String> {
    let mut workflows = WorkflowCode::new();
    for entry in durable_entries {
        let dispatcher = durable_cb.ok_or_else(|| {
            format!(
                "durable workflow {} v{} registered without durableBody callback",
                entry.name, entry.version.0
            )
        })?;
        let Some(key) = workflow_code_key(&entry.name, &entry.version) else {
            continue;
        };
        let body = Arc::new(JsDurableBody {
            workflow_name: entry.name.clone(),
            version: key.version.get(),
            dispatcher: Arc::clone(dispatcher),
        });
        match workflows.register_durable(key, body) {
            Ok(()) | Err(CodeRegistrationRefused::WorkflowCodeRegistered { .. }) => {}
        }
    }
    for entry in graph_entries {
        let dispatcher = graph_cb.ok_or_else(|| {
            format!(
                "graph workflow {} v{} registered without graphBuilder callback",
                entry.name, entry.version.0
            )
        })?;
        let Some(key) = workflow_code_key(&entry.name, &entry.version) else {
            continue;
        };
        let builder = Arc::new(TextGraphBuilder(JsGraphTextBuilder {
            dispatcher: Arc::clone(dispatcher),
        }));
        match workflows.register_graph(&key, builder) {
            Ok(()) | Err(CodeRegistrationRefused::WorkflowCodeRegistered { .. }) => {}
        }
    }
    Ok(workflows)
}

/// The owner of a value type check and its key, or none when the owner
/// cannot hold its name or its version: no body or builder is registered
/// under that name or version (see [`build_app_code_parts`]), and the check
/// refuses its declaration. Pure.
fn convert_value_type_owner(dto: ValueTypeOwnerDto) -> Option<(StoredValueOwner, String)> {
    match dto {
        ValueTypeOwnerDto::TaskOutcome { owner_key, name } => RegisteredName::new(name)
            .ok()
            .map(|name| (StoredValueOwner::TaskOutcome(name), owner_key)),
        ValueTypeOwnerDto::TaskInput { owner_key, name } => RegisteredName::new(name)
            .ok()
            .map(|name| (StoredValueOwner::TaskInput(name), owner_key)),
        ValueTypeOwnerDto::WorkflowOutcome {
            owner_key,
            name,
            version,
        } => workflow_code_key(&name, &version).map(|key| {
            (
                StoredValueOwner::WorkflowOutcome {
                    name: key.name,
                    version: key.version,
                },
                owner_key,
            )
        }),
        ValueTypeOwnerDto::WorkflowInput {
            owner_key,
            name,
            version,
        } => workflow_code_key(&name, &version).map(|key| {
            (
                StoredValueOwner::WorkflowInput {
                    name: key.name,
                    version: key.version,
                },
                owner_key,
            )
        }),
        ValueTypeOwnerDto::DurableStepOutcome {
            owner_key,
            name,
            version,
            step,
        } => workflow_code_key(&name, &version).and_then(|key| {
            RegisteredName::new(step).ok().map(|step| {
                (
                    StoredValueOwner::DurableStepOutcome {
                        function: key.name,
                        version: key.version,
                        step,
                    },
                    owner_key,
                )
            })
        }),
    }
}

/// Register one JS notice handler on an `EventHandlerSet`.
pub fn add_js_notice_handler(
    set: &mut EventHandlerSet,
    name: String,
    callback: Arc<JsCallback<NativeNoticeInvocation, NativeNoticeAnswer>>,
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
    callback: Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer>>,
) -> AsyncStandIn {
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let cb = Arc::clone(&callback);
        let name = task_name.clone();
        Box::pin(async move {
            let attempt = CoreAttempt::from_test_view(&view, handle);
            let input = view.input;
            let occupant = attempt.occupant();
            let answer = body_answer(&cb, &name, |run_work_token| {
                task_invocation(name.clone(), attempt, input, occupant, run_work_token)
            })
            .await;
            match answer {
                Ok(ans) => decode_stand_in_answer(ans),
                Err(failure) => stand_in_client_end(failure.client_end(), &failure.to_string()),
            }
        })
    })
}

/// Build a `TestRuntime` database-step stand-in backed by a JS callback.
pub fn make_db_step_stand_in(
    task_name: String,
    callback: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer>>,
) -> DatabaseStepStandIn {
    Arc::new(JsDatabaseStepBody {
        task_name,
        dispatcher: callback,
    })
}

fn task_invocation(
    task_name: String,
    attempt: CoreAttempt,
    input: Vec<u8>,
    occupant: LoopOccupant,
    run_work_token: Option<BigInt>,
) -> NativeTaskInvocation {
    NativeTaskInvocation {
        task_name,
        attempt,
        input: Uint8Array::new(input),
        place: NativeBodyPlace {
            occupant,
            run_work_token,
        },
    }
}

struct JsAsyncTask {
    task_name: String,
    dispatcher: Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer>>,
}

impl AsyncTaskFn for JsAsyncTask {
    /// The call of the body waits in the queue of the JavaScript thread, and the
    /// thread begins it ([`crate::call::callback`] notes it at the take of the call).
    fn body_start(&self) -> AsyncBodyStart {
        AsyncBodyStart::OnTheHostLoop
    }

    fn execute(&self, args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let Ok(attempt_handle) = current_attempt() else {
                panic!("client defect: no AttemptHandle in task scope");
            };
            let scope = run_task_attempt().ok();
            let attempt = CoreAttempt::from_scope(
                attempt_handle,
                self.task_name.clone(),
                scope,
                run_cancel_signal().ok(),
                end_path_latch().ok(),
            );
            let occupant = attempt.occupant();
            // The body reads a stop through its attempt; the core drops this future after the cancel grace.
            let answer = body_answer(&self.dispatcher, &self.task_name, |run_work_token| {
                task_invocation(
                    self.task_name.clone(),
                    attempt,
                    args,
                    occupant,
                    run_work_token,
                )
            })
            .await;
            match answer {
                Ok(ans) => decode_raw_task_answer(ans),
                Err(failure) => task_client_end(failure.client_end(), &failure.to_string()),
            }
        })
    }
}

/// The body of a task of the execution kind `SHARED_THREAD`: the core calls it synchronously on a blocking thread (a
/// thread seat of a shared child, or a blocking thread of the test runtime), and the JavaScript thread runs the
/// user's body in a worker-thread seat and settles the callback when the body returns.
struct JsBlockingTask {
    task_name: String,
    dispatcher: Arc<JsCallback<NativeTaskInvocation, NativeTaskAnswer>>,
    /// None: JavaScript runs the body with no worker-thread seat.
    seat_starter: Option<Arc<SeatStarter>>,
}

impl BlockingTaskFn for JsBlockingTask {
    fn execute(&self, args: Vec<u8>) -> RawTaskResult {
        let Ok(attempt_handle) = current_attempt() else {
            panic!("client defect: no AttemptHandle in blocking task scope");
        };
        let scope = run_task_attempt().ok();
        let attempt = CoreAttempt::from_scope(
            attempt_handle,
            self.task_name.clone(),
            scope,
            run_cancel_signal().ok(),
            end_path_latch().ok(),
        );
        let occupant = attempt.occupant();
        let inv = task_invocation(self.task_name.clone(), attempt, args, occupant, None);
        match self.dispatcher.call_sync(inv) {
            Ok(ans) => decode_raw_task_answer(ans),
            Err(failure) => task_client_end(
                client_end_of_callback(&failure),
                &format!("task callback failed: {failure:?}"),
            ),
        }
    }

    fn take_host_seat(&self) -> HostSeat {
        match &self.seat_starter {
            Some(starter) => take_seat(starter),
            None => HostSeat::NotNeeded,
        }
    }

    fn return_host_seat(&self) {
        if self.seat_starter.is_some() {
            return_seat();
        }
    }
}

struct JsDatabaseStepBody {
    task_name: String,
    dispatcher: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer>>,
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
    dispatcher: Arc<JsCallback<NativeDbStepInvocation, NativeTaskAnswer>>,
    mut tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
) -> DatabaseStepFuture<'a> {
    Box::pin(async move {
        let (step_tx, mut stmt_rx) = CoreStepTx::pair();
        let occupant = code_of_wake_up(tx.workflow_run_id());
        let host_wait = tx.waits_for_its_host();
        let mut host_fut = Box::pin(step_body_answer(
            &dispatcher,
            &task_name,
            host_wait,
            |run_work_token| NativeDbStepInvocation {
                task_name: task_name.clone(),
                tx: step_tx,
                input: Uint8Array::new(plain_input),
                place: NativeBodyPlace {
                    occupant,
                    run_work_token,
                },
            },
        ));
        let raw_outcome = loop {
            tokio::select! {
                biased;
                done = &mut host_fut => break done,
                msg = stmt_rx.recv() => match msg {
                    Some(StepTxMsg::Statement { statement, reply }) => {
                        let outcome = run_step_statement(&mut tx, &statement).await;
                        let _ignored = reply.send(outcome);
                    }
                    Some(StepTxMsg::CallerWire { call, reply }) => {
                        let wire_reply =
                            tx.run_caller_wire(call, ClientFamily::TypeScript).await;
                        let _ignored = reply.send(wire_reply);
                    }
                    None => break host_fut.await,
                }
            }
        };
        match raw_outcome {
            Ok(ans) => decode_db_step_answer(ans),
            Err(failure) => Err(step_client_end(failure.client_end(), &failure.to_string())),
        }
    })
}

/// The occupant of the event loop for code that runs inside a wake-up of the workflow run `workflow_run_id`. Pure.
fn code_of_wake_up(workflow_run_id: Uuid) -> LoopOccupant {
    LoopOccupant::WakeUp {
        workflow_run_id: workflow_run_id.to_string(),
    }
}

struct JsDurableBody {
    workflow_name: String,
    version: i16,
    dispatcher: Arc<JsCallback<NativeDurableInvocation, NativeDurableAnswer>>,
}

impl DurableBody for JsDurableBody {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let workflow_name = self.workflow_name.clone();
        let version = i32::from(self.version);
        let dispatcher = Arc::clone(&self.dispatcher);
        Box::pin(async move {
            let answer = body_answer(&dispatcher, &workflow_name, |run_work_token| {
                NativeDurableInvocation {
                    workflow_name: workflow_name.clone(),
                    version,
                    context: CoreDurableContext::new(context.clone()),
                    place: NativeBodyPlace {
                        occupant: code_of_wake_up(context.workflow_run_id()),
                        run_work_token,
                    },
                }
            })
            .await;
            let end = match answer {
                Ok(ans) => decode_durable_answer(ans),
                Err(failure) => HostBodyEnd::Raised {
                    error_type: BoundedText::new("Error"),
                    message: BoundedText::new(&failure.to_string()),
                },
            };
            context.settle_body_end(end).await
        })
    }
}

struct JsGraphTextBuilder {
    dispatcher: Arc<JsCallback<NativeGraphInvocation, NativeGraphAnswer>>,
}

/// The plain input of a graph build. A stored input that is opaque has no plain bytes: the build fails instead of
/// building the graph of empty bytes.
fn graph_plain_input(plain_input: Option<Vec<u8>>) -> Result<Vec<u8>, GraphBuildUserError> {
    match plain_input {
        Some(input) => Ok(input),
        None => Err(GraphBuildUserError::new(
            "graph build has no plain input: the stored input is opaque",
        )),
    }
}

impl GraphTextBuilder for JsGraphTextBuilder {
    fn build_text<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        let workflow_name = ctx.workflow_name.clone();
        let version = i32::from(ctx.version);
        let input = ctx.plain_input.clone();
        let origin_json = workflow_origin_json(&ctx.origin);
        let root_origin_json = workflow_origin_json(&ctx.root_origin);
        let occupant = code_of_wake_up(ctx.workflow_run_id);
        let dispatcher = Arc::clone(&self.dispatcher);
        Box::pin(async move {
            let input = graph_plain_input(input)?;
            let answer = body_answer(&dispatcher, &workflow_name, |run_work_token| {
                NativeGraphInvocation {
                    workflow_name: workflow_name.clone(),
                    version,
                    input: Uint8Array::new(input),
                    origin_json,
                    root_origin_json,
                    place: NativeBodyPlace {
                        occupant,
                        run_work_token,
                    },
                }
            })
            .await;
            match answer {
                Ok(answer) => decode_graph_answer(answer),
                Err(failure) => Err(GraphBuildUserError::new(failure.to_string()).into()),
            }
        })
    }
}

/// The blueprint text of a graph answer, or why the builder gave none. A missing member is a client defect.
fn decode_graph_answer(answer: NativeGraphAnswer) -> Result<String, GraphTextFailure> {
    match answer.kind.as_str() {
        "BLUEPRINT" => Ok(answer_text(
            answer.blueprint_json,
            "graph answer BLUEPRINT",
            "blueprintJson",
        )),
        "RAISED" => Err(GraphBuildUserError::new(answer_text(
            answer.message,
            "graph answer RAISED",
            "message",
        ))
        .into()),
        "INPUT_UNREADABLE" => Err(GraphTextFailure::InputUnreadable(GraphInputUnreadable {
            declared_type: answer_text(
                answer.declared_type,
                "graph answer INPUT_UNREADABLE",
                "declaredType",
            ),
            cause: answer_text(answer.cause, "graph answer INPUT_UNREADABLE", "cause"),
        })),
        other => {
            Err(GraphBuildUserError::new(format!("graph answer of unknown kind {other:?}")).into())
        }
    }
}

/// The end that the core builds for a body outcome: a failed outcome the body never looked at or
/// returned, or a Maybe outcome the body never looked at. The core gives the code and the message,
/// so the three clients end the same way.
enum BodyOutcomeEnd {
    NeverLookedAt(UnhandledFailedOutcome),
    MaybeNeverLookedAt(UnhandledMaybeOutcome),
    Returned(ReturnedFailedOutcome),
}

impl BodyOutcomeEnd {
    fn code(&self) -> BuiltInCode {
        match self {
            Self::NeverLookedAt(_) => BuiltInCode::UnhandledFailedOutcome,
            Self::MaybeNeverLookedAt(_) => BuiltInCode::UnhandledMaybeOutcome,
            Self::Returned(end) => end.code(),
        }
    }

    fn message(&self) -> String {
        match self {
            Self::NeverLookedAt(end) => end.message(),
            Self::MaybeNeverLookedAt(end) => end.message(),
            Self::Returned(end) => end.message(),
        }
    }

    fn error_data(&self) -> Option<Vec<u8>> {
        match self {
            Self::NeverLookedAt(_) => None,
            Self::MaybeNeverLookedAt(_) => None,
            Self::Returned(end) => end.error_data().map(|bytes| bytes.to_vec()),
        }
    }

    fn into_task_error(self) -> TaskError {
        match self {
            Self::NeverLookedAt(end) => end.into_task_error(),
            Self::MaybeNeverLookedAt(end) => end.into_task_error(),
            Self::Returned(end) => end.into_task_error(),
        }
    }

    fn into_body_result(self) -> DurableBodyResult {
        match self {
            Self::NeverLookedAt(end) => end.into_body_result(),
            Self::MaybeNeverLookedAt(end) => end.into_body_result(),
            Self::Returned(end) => end.into_body_result(),
        }
    }
}

/// The names that an answer of a body outcome end carries.
struct BodyOutcomeNames {
    call: Option<String>,
    outcome: Option<String>,
    reason_code: Option<String>,
    /// The encoded cause data of a returned failed outcome. Absent for every other kind.
    error_data: Option<Vec<u8>>,
}

/// Reads a body end of kind `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`, `FAILED_OUTCOME_RETURNED` or
/// `RETURNED_CAUSE_ABOVE_STORED_MAXIMUM` (the data of the returned outcome was not sent). A name that the core refuses (missing, empty, over the bound) and any
/// other kind are an `Err` with the reason as text.
fn body_outcome_end(kind: &str, names: BodyOutcomeNames) -> Result<BodyOutcomeEnd, String> {
    let call = names.call.unwrap_or_default();
    let outcome = names.outcome.unwrap_or_default();
    match kind {
        "UNHANDLED_FAILED_OUTCOME" => UnhandledFailedOutcome::new(&call, &outcome)
            .map(BodyOutcomeEnd::NeverLookedAt)
            .map_err(|refused| refused.to_string()),
        "UNHANDLED_MAYBE_OUTCOME" => UnhandledMaybeOutcome::new(&call, &outcome)
            .map(BodyOutcomeEnd::MaybeNeverLookedAt)
            .map_err(|refused| refused.to_string()),
        "FAILED_OUTCOME_RETURNED" => {
            let end = ReturnedFailedOutcome::new(
                &call,
                &outcome,
                names.reason_code.as_deref().unwrap_or(""),
            )
            .map_err(|refused| refused.to_string())?;
            let end = match names.error_data {
                Some(bytes) => end
                    .with_error_data(bytes)
                    .map_err(|refused| refused.to_string())?,
                None => end,
            };
            Ok(BodyOutcomeEnd::Returned(end))
        }
        "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM" => {
            ReturnedFailedOutcome::new(&call, &outcome, names.reason_code.as_deref().unwrap_or(""))
                .map(|end| BodyOutcomeEnd::Returned(end.with_cause_above_stored_maximum()))
                .map_err(|refused| refused.to_string())
        }
        other => Err(format!("{other:?} is not the kind of a body outcome end")),
    }
}

/// A required text of a body answer. A missing member is a client defect, not an empty text.
fn answer_text(value: Option<String>, subject: &str, member: &str) -> String {
    match value {
        Some(text) => text,
        None => panic!("client defect: {subject} names no {member}"),
    }
}

/// Required bytes of a body answer. A missing member is a client defect, not empty bytes.
fn answer_bytes(value: Option<JsBytes>, subject: &str, member: &str) -> Vec<u8> {
    match value {
        Some(bytes) => bytes.into_vec(),
        None => panic!("client defect: {subject} names no {member}"),
    }
}

/// The declared-error data of a task answer as strict JSON text. Malformed bytes are a client defect and are never
/// dropped.
fn declared_error_data(bytes: Option<JsBytes>) -> Option<JsonText> {
    let text = match String::from_utf8(bytes?.into_vec()) {
        Ok(text) => text,
        Err(err) => panic!("client defect: the error_data of a task answer is not UTF-8: {err}"),
    };
    match JsonText::parse_owned(text) {
        Ok(parsed) => Some(parsed),
        Err(err) => panic!("client defect: the error_data of a task answer is not JSON: {err}"),
    }
}

fn decode_raw_task_answer(ans: NativeTaskAnswer) -> RawTaskResult {
    match ans.kind.as_str() {
        "OK" => RawTaskResult::Ok(ResultBlocks::from_vec(answer_bytes(
            ans.output,
            "task answer OK",
            "output",
        ))),
        "DECLARED_ERROR" => {
            let code = answer_text(ans.error_code, "task answer DECLARED_ERROR", "error_code");
            let data = declared_error_data(ans.error_data);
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
                Err(refused) => panic!(
                    "client defect: task answer DECLARED_ERROR has an invalid error code: {refused}"
                ),
            }
        }
        "STOP_REQUESTED" => RawTaskResult::StopRequested,
        "UNHANDLED" => task_unhandled(&answer_text(
            ans.message,
            "task answer UNHANDLED",
            "message",
        )),
        "SEAT_NOT_STARTED" => RawTaskResult::Err(TaskError::from_built_in_code(
            BuiltInCode::AttemptLostSeatStartFailed,
            answer_text(ans.message, "task answer SEAT_NOT_STARTED", "message"),
        )),
        "NOT_STARTED" => answered_client_end(ClientEnd::BeforeBodyStart, ans.message),
        "CHILD_PROCESS_ENDED" => answered_client_end(ClientEnd::ChildProcessEnded, ans.message),
        "ENCODE_RAISED" => answered_client_end(ClientEnd::ResultEncodeRaised, ans.message),
        "CLIENT_DEFECT" => answered_client_end(ClientEnd::ClientDefect, ans.message),
        outcome_end @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => {
            let names = BodyOutcomeNames {
                call: ans.call,
                outcome: ans.outcome,
                reason_code: ans.reason_code,
                error_data: ans.error_data.map(JsBytes::into_vec),
            };
            match body_outcome_end(outcome_end, names) {
                Ok(end) => RawTaskResult::Err(end.into_task_error()),
                Err(refused) => task_client_end(ClientEnd::ClientDefect, &refused),
            }
        }
        other => task_client_end(
            ClientEnd::ClientDefect,
            &format!("unknown task answer kind {other:?}"),
        ),
    }
}

/// The end of a task answer of the client end `end`, whose cause is `message`.
fn answered_client_end(end: ClientEnd, message: Option<String>) -> RawTaskResult {
    task_client_end(
        end,
        &answer_text(message, "task answer of a client end", "message"),
    )
}

/// The end of a task attempt that the client gives as `end`, with `message`.
fn task_client_end(end: ClientEnd, message: &str) -> RawTaskResult {
    RawTaskResult::Err(TaskError::of_client_end(end, message))
}

/// The end of a database step that the client gives as `end`, with `message`.
fn step_client_end(end: ClientEnd, message: &str) -> DatabaseStepBodyError {
    DatabaseStepBodyError::ClientEnd {
        end,
        message: message.to_owned(),
    }
}

fn decode_stand_in_answer(ans: NativeTaskAnswer) -> StandInResult {
    match ans.kind.as_str() {
        "OK" => StandInResult::Completed(answer_bytes(ans.output, "stand-in answer OK", "output")),
        "DECLARED_ERROR" => StandInResult::Failed(StandInFailure {
            error_code: answer_text(
                ans.error_code,
                "stand-in answer DECLARED_ERROR",
                "error_code",
            ),
            error_message: ans.error_message,
            error_data: ans.error_data.map(JsBytes::into_vec),
        }),
        "UNHANDLED" => stand_in_unhandled(&answer_text(
            ans.message,
            "stand-in answer UNHANDLED",
            "message",
        )),
        outcome_end @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => {
            let names = BodyOutcomeNames {
                call: ans.call,
                outcome: ans.outcome,
                reason_code: ans.reason_code,
                error_data: ans.error_data.map(JsBytes::into_vec),
            };
            match body_outcome_end(outcome_end, names) {
                Ok(end) => StandInResult::Failed(StandInFailure {
                    error_code: end.code().as_str().to_owned(),
                    error_message: Some(end.message()),
                    error_data: end.error_data(),
                }),
                Err(refused) => stand_in_client_end(ClientEnd::ClientDefect, &refused),
            }
        }
        "ENCODE_RAISED" => stand_in_client_end(
            ClientEnd::ResultEncodeRaised,
            &answer_text(ans.message, "stand-in answer ENCODE_RAISED", "message"),
        ),
        "CLIENT_DEFECT" => stand_in_client_end(
            ClientEnd::ClientDefect,
            &answer_text(ans.message, "stand-in answer CLIENT_DEFECT", "message"),
        ),
        "STOP_REQUESTED" => StandInResult::StopRequested,
        other => stand_in_client_end(
            ClientEnd::ClientDefect,
            &format!("unknown stand-in answer kind {other:?}"),
        ),
    }
}

/// The end of a stand-in attempt that the client gives as `end`, with
/// `message`: the code of the end, as a registered body ends. Pure.
fn stand_in_client_end(end: ClientEnd, message: &str) -> StandInResult {
    StandInResult::Failed(StandInFailure {
        error_code: end.code().as_str().to_owned(),
        error_message: Some(message.to_owned()),
        error_data: None,
    })
}

fn decode_db_step_answer(ans: NativeTaskAnswer) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match ans.kind.as_str() {
        "OK" => returned_step_output(answer_bytes(
            ans.output,
            "database step answer OK",
            "output",
        )),
        "DECLARED_ERROR" => Err(DatabaseStepBodyError::Declared {
            error_code: answer_text(
                ans.error_code,
                "database step answer DECLARED_ERROR",
                "error_code",
            ),
            error_message: ans.error_message,
            error_data: ans.error_data.map(JsBytes::into_vec),
        }),
        "UNHANDLED" => Err(DatabaseStepBodyError::Unhandled(answer_text(
            ans.message,
            "database step answer UNHANDLED",
            "message",
        ))),
        "ENCODE_RAISED" => Err(step_client_end(
            ClientEnd::ResultEncodeRaised,
            &answer_text(ans.message, "database step answer ENCODE_RAISED", "message"),
        )),
        "CLIENT_DEFECT" => Err(step_client_end(
            ClientEnd::ClientDefect,
            &answer_text(ans.message, "database step answer CLIENT_DEFECT", "message"),
        )),
        outcome_end @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => {
            let names = BodyOutcomeNames {
                call: ans.call,
                outcome: ans.outcome,
                reason_code: ans.reason_code,
                error_data: ans.error_data.map(JsBytes::into_vec),
            };
            match body_outcome_end(outcome_end, names) {
                Ok(end) => Err(DatabaseStepBodyError::Declared {
                    error_code: end.code().as_str().to_owned(),
                    error_message: Some(end.message()),
                    error_data: end.error_data(),
                }),
                Err(refused) => Err(step_client_end(ClientEnd::ClientDefect, &refused)),
            }
        }
        "STOP_REQUESTED" => Err(step_client_end(
            ClientEnd::ClientDefect,
            "a database step body returned StopRequested: only the body of a task attempt can \
             stop at a stop request",
        )),
        other => Err(step_client_end(
            ClientEnd::ClientDefect,
            &format!("unknown database step answer kind {other:?}"),
        )),
    }
}

fn decode_durable_answer(ans: NativeDurableAnswer) -> HostBodyEnd {
    match ans.kind.as_str() {
        "SUSPENDED" => HostBodyEnd::Suspended,
        "RETURN_REFUSED" => {
            let subject = "durable answer RETURN_REFUSED";
            refused_return(
                &answer_text(ans.error_code, subject, "errorCode"),
                &answer_text(ans.message, subject, "message"),
            )
        }
        "RAISED" => HostBodyEnd::Raised {
            error_type: BoundedText::new(&answer_text(
                ans.error_type,
                "durable answer RAISED",
                "error_type",
            )),
            message: BoundedText::new(&answer_text(
                ans.message,
                "durable answer RAISED",
                "message",
            )),
        },
        "RECORD_UNREADABLE" => {
            let record_text = answer_text(ans.record, "durable answer RECORD_UNREADABLE", "record");
            let Some(record) = UnreadableRecord::from_name(&record_text) else {
                return HostBodyEnd::Raised {
                    error_type: BoundedText::new("ValueError"),
                    message: BoundedText::new(&format!(
                        "durable answer RECORD_UNREADABLE names an unknown record {record_text:?}"
                    )),
                };
            };
            HostBodyEnd::RecordUnreadable {
                record,
                declared_type: BoundedText::new(&answer_text(
                    ans.declared_type,
                    "durable answer RECORD_UNREADABLE",
                    "declaredType",
                )),
                cause: BoundedText::new(&answer_text(
                    ans.cause,
                    "durable answer RECORD_UNREADABLE",
                    "cause",
                )),
            }
        }
        "COMPLETED" => returned_workflow_output(answer_bytes(
            ans.output,
            "durable answer COMPLETED",
            "output",
        )),
        "FAILED" => HostBodyEnd::Returned(DurableBodyResult::Failed {
            error_code: answer_text(ans.error_code, "durable answer FAILED", "error_code"),
            error_message: ans.error_message,
            error_data: ans.error_data.map(JsBytes::into_vec),
        }),
        "OUTPUT_ABOVE_STORED_MAXIMUM" => {
            HostBodyEnd::Returned(EndAboveStoredMaximum::Output.into_body_result())
        }
        "ERROR_DATA_ABOVE_STORED_MAXIMUM" => {
            let end = EndAboveStoredMaximum::ErrorData {
                error_code: answer_text(
                    ans.error_code,
                    "durable answer ERROR_DATA_ABOVE_STORED_MAXIMUM",
                    "error_code",
                ),
            };
            HostBodyEnd::Returned(end.into_body_result())
        }
        "NEW_SEGMENT" => {
            let target_version = match ans.target_version {
                Some(version) => match i16::try_from(version) {
                    Ok(version) => Some(version),
                    Err(_) => panic!(
                        "client defect: durable answer NEW_SEGMENT has a target_version outside i16: {version}"
                    ),
                },
                None => None,
            };
            HostBodyEnd::Returned(DurableBodyResult::NewSegment {
                carry_bytes: answer_bytes(ans.carry, "durable answer NEW_SEGMENT", "carry"),
                target_version,
            })
        }
        outcome_end @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => {
            let names = BodyOutcomeNames {
                call: ans.call,
                outcome: ans.outcome,
                reason_code: ans.reason_code,
                error_data: ans.error_data.map(JsBytes::into_vec),
            };
            match body_outcome_end(outcome_end, names) {
                Ok(end) => HostBodyEnd::Returned(end.into_body_result()),
                Err(refused) => HostBodyEnd::Raised {
                    error_type: BoundedText::new("Error"),
                    message: BoundedText::new(&refused),
                },
            }
        }
        "YIELD" => HostBodyEnd::Returned(DurableBodyResult::Yield),
        "CANCELLED_BY_END_REQUEST" => {
            let cmd_str = answer_text(
                ans.command_id,
                "durable answer CANCELLED_BY_END_REQUEST",
                "command_id",
            );
            match Uuid::parse_str(&cmd_str) {
                Ok(command_id) => {
                    let cancelled = EndRunCancelled::of_command_id(command_id);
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
    perennial_core::host::task_body_built_in_end(code, message)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn task_answer(kind: &str) -> NativeTaskAnswer {
        NativeTaskAnswer {
            kind: kind.to_owned(),
            output: None,
            error_code: None,
            error_message: None,
            error_data: None,
            message: None,
            call: None,
            outcome: None,
            reason_code: None,
        }
    }

    fn durable_answer(kind: &str) -> NativeDurableAnswer {
        NativeDurableAnswer {
            kind: kind.to_owned(),
            output: None,
            error_code: None,
            error_message: None,
            error_data: None,
            carry: None,
            target_version: None,
            command_id: None,
            error_type: None,
            message: None,
            call: None,
            outcome: None,
            reason_code: None,
            record: None,
            declared_type: None,
            cause: None,
        }
    }

    #[test]
    fn a_graph_build_with_no_plain_input_fails_instead_of_building_empty_bytes() {
        let failed = graph_plain_input(None).expect_err("an opaque input has no plain bytes");
        assert!(failed.message.contains("no plain input"), "{failed}");
        assert_eq!(
            graph_plain_input(Some(b"{}".to_vec())).expect("plain bytes stay"),
            b"{}".to_vec()
        );
    }

    #[test]
    fn a_graph_answer_gives_its_text_its_error_or_the_unreadable_input() {
        let answer = |kind: &str| NativeGraphAnswer {
            kind: kind.to_owned(),
            blueprint_json: Some("{}".to_owned()),
            message: Some("no graph".to_owned()),
            declared_type: Some("Month".to_owned()),
            cause: Some("expected number".to_owned()),
        };
        assert_eq!(
            decode_graph_answer(answer("BLUEPRINT")),
            Ok("{}".to_owned())
        );
        assert_eq!(
            decode_graph_answer(answer("RAISED")),
            Err(GraphTextFailure::Raised(GraphBuildUserError::new(
                "no graph"
            )))
        );
        assert_eq!(
            decode_graph_answer(answer("INPUT_UNREADABLE")),
            Err(GraphTextFailure::InputUnreadable(GraphInputUnreadable {
                declared_type: "Month".to_owned(),
                cause: "expected number".to_owned(),
            }))
        );
    }

    #[test]
    #[should_panic(expected = "task answer DECLARED_ERROR names no error_code")]
    fn a_task_declared_error_answer_without_a_code_is_a_defect() {
        let _ = decode_raw_task_answer(task_answer("DECLARED_ERROR"));
    }

    #[test]
    fn a_task_stop_requested_answer_decodes_to_raw_stop_requested() {
        assert!(
            matches!(
                decode_raw_task_answer(task_answer("STOP_REQUESTED")),
                RawTaskResult::StopRequested
            ),
            "expected RawTaskResult::StopRequested"
        );
    }

    #[test]
    fn a_stand_in_that_returns_a_stop_gives_the_result_of_a_registered_body_with_that_return() {
        assert_eq!(
            decode_stand_in_answer(task_answer("STOP_REQUESTED")),
            StandInResult::StopRequested
        );
    }

    /// The code of the end of a task answer. Pure.
    fn code_of(end: &RawTaskResult) -> Option<BuiltInCode> {
        match end {
            RawTaskResult::Err(error) => error.error_code.as_built_in_code(),
            RawTaskResult::Ok(_) | RawTaskResult::OverBound(_) | RawTaskResult::StopRequested => {
                None
            }
        }
    }

    /// Each answer kind of a client end gives its own code, and an answer of a
    /// kind that the bridge does not know is a defect of the client. Before,
    /// each of them ended `UNHANDLED_EXCEPTION`.
    #[test]
    fn each_client_end_of_a_task_answer_gives_its_own_code() {
        for (kind, code) in [
            ("NOT_STARTED", BuiltInCode::AttemptLostBeforeBodyStart),
            (
                "CHILD_PROCESS_ENDED",
                BuiltInCode::AttemptLostAsChildProcessEnded,
            ),
            ("ENCODE_RAISED", BuiltInCode::ResultEncodeRaised),
            ("CLIENT_DEFECT", BuiltInCode::AttemptLostClientDefect),
        ] {
            let mut answer = task_answer(kind);
            answer.message = Some("why".to_owned());
            assert_eq!(
                code_of(&decode_raw_task_answer(answer)),
                Some(code),
                "{kind}"
            );
        }
        assert_eq!(
            code_of(&decode_raw_task_answer(task_answer("NOT_A_KIND"))),
            Some(BuiltInCode::AttemptLostClientDefect)
        );
    }

    /// A stand-in of the test runtime ends as the registered body does: each
    /// client end gives its own code, and an outcome end that does not read or
    /// a kind that the bridge does not know is a defect of the client. Before,
    /// each of them ended `UNHANDLED_EXCEPTION`.
    #[test]
    fn each_client_end_of_a_stand_in_answer_gives_its_own_code() {
        let code_of = |result: StandInResult| match result {
            StandInResult::Failed(failure) => failure.error_code,
            StandInResult::Completed(_) | StandInResult::StopRequested => String::new(),
        };
        for (kind, code) in [
            ("ENCODE_RAISED", BuiltInCode::ResultEncodeRaised),
            ("CLIENT_DEFECT", BuiltInCode::AttemptLostClientDefect),
            ("NOT_A_KIND", BuiltInCode::AttemptLostClientDefect),
            (
                "FAILED_OUTCOME_RETURNED",
                BuiltInCode::AttemptLostClientDefect,
            ),
        ] {
            let mut answer = task_answer(kind);
            answer.message = Some("why".to_owned());
            assert_eq!(
                code_of(decode_stand_in_answer(answer)),
                code.as_str(),
                "{kind}"
            );
        }
        let mut raised = task_answer("ENCODE_RAISED");
        raised.message = Some("the encode of the returned value threw TypeError: x".to_owned());
        let StandInResult::Failed(failure) = decode_stand_in_answer(raised) else {
            panic!("a raised encode is a failure");
        };
        assert_eq!(
            failure.error_message.as_deref(),
            Some("the encode of the returned value threw TypeError: x")
        );
    }

    /// A call of a body that never reached JavaScript ran no body; one whose
    /// environment ended may have ended a body that ran; every other failure of
    /// the call is a defect of the package or the bridge.
    #[test]
    fn a_body_call_with_no_answer_ends_by_its_cause() {
        use crate::call::callback::{CallbackFailure, NotRunCause};
        assert_eq!(
            client_end_of_callback(&CallbackFailure::NotRun {
                cause: NotRunCause::QueueFull,
            }),
            ClientEnd::BeforeBodyStart
        );
        assert_eq!(
            client_end_of_callback(&CallbackFailure::NotRun {
                cause: NotRunCause::EnvClosing,
            }),
            ClientEnd::ChildProcessEnded
        );
        assert_eq!(
            client_end_of_callback(&CallbackFailure::Panicked {
                cause: "the read broke".to_owned(),
            }),
            ClientEnd::ClientDefect
        );
    }

    #[test]
    fn a_database_step_that_returns_a_stop_is_told_that_no_stop_request_reaches_it() {
        match decode_db_step_answer(task_answer("STOP_REQUESTED")) {
            Err(DatabaseStepBodyError::ClientEnd {
                end: ClientEnd::ClientDefect,
                message,
            }) => {
                assert!(message.contains("returned StopRequested"), "{message}");
            }
            other => panic!("the step does not end as a client defect: {other:?}"),
        }
    }

    #[test]
    #[should_panic(expected = "the error_data of a task answer is not JSON")]
    fn a_task_declared_error_answer_with_malformed_data_is_a_defect() {
        let mut answer = task_answer("DECLARED_ERROR");
        answer.error_code = Some("DECLARED".to_owned());
        answer.error_data = Some(JsBytes::of(b"{not json"));
        let _ = decode_raw_task_answer(answer);
    }

    #[test]
    #[should_panic(expected = "stand-in answer DECLARED_ERROR names no error_code")]
    fn a_stand_in_declared_error_answer_without_a_code_is_a_defect() {
        let _ = decode_stand_in_answer(task_answer("DECLARED_ERROR"));
    }

    #[test]
    #[should_panic(expected = "database step answer DECLARED_ERROR names no error_code")]
    fn a_database_step_declared_error_answer_without_a_code_is_a_defect() {
        let _ = decode_db_step_answer(task_answer("DECLARED_ERROR"));
    }

    #[test]
    #[should_panic(expected = "durable answer COMPLETED names no output")]
    fn a_durable_completed_answer_without_output_is_a_defect() {
        let _ = decode_durable_answer(durable_answer("COMPLETED"));
    }

    #[test]
    #[should_panic(expected = "durable answer NEW_SEGMENT names no carry")]
    fn a_durable_new_segment_answer_without_carry_is_a_defect() {
        let _ = decode_durable_answer(durable_answer("NEW_SEGMENT"));
    }

    #[test]
    #[should_panic(expected = "durable answer CANCELLED_BY_END_REQUEST names no command_id")]
    fn a_durable_cancelled_answer_without_command_id_is_a_defect() {
        let _ = decode_durable_answer(durable_answer("CANCELLED_BY_END_REQUEST"));
    }

    #[test]
    #[should_panic(expected = "durable answer FAILED names no error_code")]
    fn a_durable_failed_answer_without_error_code_is_a_defect() {
        let _ = decode_durable_answer(durable_answer("FAILED"));
    }

    #[cfg(not(target_env = "musl"))]
    #[test]
    fn declared_error_data_makes_no_large_copy() {
        let mut json = String::with_capacity(66_000);
        json.push('"');
        for _ in 0..65_536 {
            json.push('a');
        }
        json.push('"');
        let input = JsBytes::of(json.as_bytes());
        let (parsed, counts) =
            crate::efficiency_alloc::measure_allocs(|| declared_error_data(Some(input)));
        assert!(parsed.is_some());
        assert!(
            counts.large_allocs <= 1,
            "declared_error_data: expected <= 1 large (>=64 KiB) allocation, observed {} ({} total allocs, {} bytes)",
            counts.large_allocs, counts.allocs, counts.bytes
        );
    }

    #[cfg(not(target_env = "musl"))]
    #[test]
    fn task_fn_execute_moves_its_input_into_the_uint8_array() {
        use std::sync::Mutex;

        struct CapturingTask {
            captured: Mutex<Option<Uint8Array>>,
        }

        impl AsyncTaskFn for CapturingTask {
            fn execute(
                &self,
                args: Vec<u8>,
            ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
                Box::pin(async move {
                    *self.captured.lock().expect("lock") = Some(Uint8Array::new(args));
                    RawTaskResult::StopRequested
                })
            }
        }

        impl BlockingTaskFn for CapturingTask {
            fn execute(&self, args: Vec<u8>) -> RawTaskResult {
                *self.captured.lock().expect("lock") = Some(Uint8Array::new(args));
                RawTaskResult::StopRequested
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");

        let async_input = vec![b'a'; 65_536];
        let async_ptr = async_input.as_ptr();
        let async_task = CapturingTask {
            captured: Mutex::new(None),
        };
        let async_dyn: &dyn AsyncTaskFn = &async_task;
        let (async_res, async_counts) =
            crate::efficiency_alloc::measure_allocs(|| rt.block_on(async_dyn.execute(async_input)));
        assert!(matches!(async_res, RawTaskResult::StopRequested));
        let captured_async = async_task
            .captured
            .lock()
            .expect("lock")
            .take()
            .expect("captured async input");
        assert_eq!(captured_async.as_ptr(), async_ptr);
        assert_eq!(captured_async.len(), 65_536);
        assert_eq!(
            async_counts.large_allocs, 0,
            "AsyncTaskFn::execute: expected 0 large (>=64 KiB) copies moving input to Uint8Array, observed {} ({} total allocs, {} bytes)",
            async_counts.large_allocs, async_counts.allocs, async_counts.bytes
        );

        let blocking_input = vec![b'b'; 65_536];
        let blocking_ptr = blocking_input.as_ptr();
        let blocking_task = CapturingTask {
            captured: Mutex::new(None),
        };
        let blocking_dyn: &dyn BlockingTaskFn = &blocking_task;
        let (blocking_res, blocking_counts) =
            crate::efficiency_alloc::measure_allocs(|| blocking_dyn.execute(blocking_input));
        assert!(matches!(blocking_res, RawTaskResult::StopRequested));
        let captured_blocking = blocking_task
            .captured
            .lock()
            .expect("lock")
            .take()
            .expect("captured blocking input");
        assert_eq!(captured_blocking.as_ptr(), blocking_ptr);
        assert_eq!(captured_blocking.len(), 65_536);
        assert_eq!(
            blocking_counts.large_allocs, 0,
            "BlockingTaskFn::execute: expected 0 large (>=64 KiB) copies moving input to Uint8Array, observed {} ({} total allocs, {} bytes)",
            blocking_counts.large_allocs, blocking_counts.allocs, blocking_counts.bytes
        );
    }
}
