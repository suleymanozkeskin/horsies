//! Host code registry (`AppCodeParts`) bridging Python task bodies, database
//! step bodies, durable bodies, graph builders, stored value type checks,
//! child start hooks, notice handlers, and `TestRuntime` stand-ins to
//! `horsies-core`.
//!
//! Async Python bodies are dispatched onto the host's `asyncio` event loop via
//! `loop.call_soon_threadsafe` and started in a fresh `contextvars.copy_context()`
//! (`loop.create_task(coro, context=copy_context())`). Blocking Python bodies
//! run directly on the core seat / blocking thread under `Python::try_attach`
//! and release the GIL around every core call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::DateTime;
use horsies_core::check::{CheckText, DeclaredNumber};
use horsies_core::client::{AttemptHandle, ClientFamily};
use horsies_core::definitions::SegmentStepLimit;
use horsies_core::events::{encode_event, AnyEvent, FeedNotice};
use horsies_core::host::step_statements::run_step_statement;
use horsies_core::host::HostLoop;
use horsies_core::host::{
    current_attempt, run_cancel_signal, run_stop_request, run_task_attempt,
    with_host_callback_mark, AppCodeParts, AppCodec, AsyncTaskFn, BlockingTaskFn, ChildHookFailure,
    ChildStartFacts, ChildStartFuture, ChildStartHook, CustomCode, DatabaseStepBody,
    DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody, DurableBodyFuture,
    DurableBodyResult, DurableContextHandle, EndRequested, EventHandlerRefused, EventHandlerSet,
    GraphBuildContext, GraphBuildUserError, GraphTextBuilder, GraphTextFuture, HandlerError,
    HostBodyEnd, NamedChildStartHook, OperationalCode, RawTaskResult, RegisteredTask, ResultBlocks,
    ReturnedFailedOutcome, RunStopRequest, StoredValueOwner, StoredValueTypeCheck, TaskError,
    TaskErrorCode, TaskErrorKind, TaskMetadata, TaskRegistrationRefused, TaskRegistry,
    TextGraphBuilder, TypeMismatch,
    UnhandledFailedOutcome, UnhandledMaybeOutcome, WorkflowCode, WorkflowCodeKey,
    WorkflowVersionNumber,
};
use horsies_core::refusal::{BoundedText, RegisteredName, RegisteredNameRefused};
use horsies_core::testing::{
    AsyncStandIn, AttemptView, BlockingStandIn, DatabaseStepStandIn, StandInFailure, StandInResult,
};
use horsies_core::values::JsonText;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::attempt::{CoreAttempt, StopSlot};
use crate::durable_context::{CoreDurableContext, CoreStepTx, StepTxMsg};
use crate::parse_config::{req_bool, req_dict, req_item, req_list, req_str};
use crate::parse_definitions::req_number;
use crate::value_codec::PyValueCodec;

/// Whether the core watches the `asyncio` event loop of the host.
#[derive(Clone, Default)]
pub enum LoopWatch {
    /// The core watches the loop: each step of a task coroutine marks its
    /// run as the holder of the loop.
    Watched(Arc<HostLoop>),
    /// No watch (a test runtime).
    #[default]
    NotWatched,
}

/// Shared slot holding the active `asyncio` event loop of the host thread.
#[derive(Clone, Default)]
pub struct EventLoopSlot {
    loop_obj: Arc<Mutex<Option<Py<PyAny>>>>,
    watch: LoopWatch,
}

impl EventLoopSlot {
    pub fn new(initial: Option<Py<PyAny>>) -> Self {
        Self {
            loop_obj: Arc::new(Mutex::new(initial)),
            watch: LoopWatch::NotWatched,
        }
    }

    /// A slot whose loop the core watches through `host_loop`.
    pub fn watched(host_loop: Arc<HostLoop>) -> Self {
        Self {
            loop_obj: Arc::new(Mutex::new(None)),
            watch: LoopWatch::Watched(host_loop),
        }
    }

    /// The coroutine of the task run `task_id`, as the loop must drive it:
    /// a watched loop gets a coroutine that holds the loop for the run
    /// during each step; an unwatched loop gets `coroutine` itself.
    pub fn coroutine_of_run<'py>(
        &self,
        coroutine: Bound<'py, PyAny>,
        task_id: Uuid,
    ) -> PyResult<Bound<'py, PyAny>> {
        match &self.watch {
            LoopWatch::NotWatched => Ok(coroutine),
            LoopWatch::Watched(host_loop) => Ok(Bound::new(
                coroutine.py(),
                HeldCoroutine {
                    coroutine: coroutine.unbind(),
                    host_loop: Arc::clone(host_loop),
                    task_id,
                },
            )?
            .into_any()),
        }
    }

    pub fn set(&self, py: Python<'_>, event_loop: &Bound<'_, PyAny>) {
        let mut guard = self.loop_obj.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some(event_loop.clone().unbind());
        let _ = py;
    }

    pub fn capture_running(&self, py: Python<'_>) {
        if let Ok(asyncio) = py.import("asyncio") {
            if let Ok(running) = asyncio.call_method0("get_running_loop") {
                self.set(py, &running);
            }
        }
    }

    pub fn get(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.loop_obj
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|l| l.clone_ref(py))
    }
}

/// Build `AppCodeParts` from Python's `code` dict plus shared `EventLoopSlot`.
pub fn parse_app_code(
    py: Python<'_>,
    code: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<AppCodeParts> {
    if let Some(ev_loop) = code.get_item("event_loop")? {
        if !ev_loop.is_none() {
            loop_slot.set(py, &ev_loop);
        }
    }
    let tasks = parse_task_bodies(&req_dict(code, "tasks")?, loop_slot)?;
    let database_steps = parse_db_step_bodies(&req_dict(code, "database_steps")?, loop_slot)?;
    let workflows = parse_workflow_code(&req_dict(code, "workflows")?, loop_slot)?;
    let value_types = parse_value_types(&req_list(code, "value_types")?)?;
    let child_start = parse_child_start_hooks(&req_list(code, "child_start")?, loop_slot)?;
    let codec = match code.get_item("value_codec")? {
        Some(obj) if !obj.is_none() => AppCodec::Codec(PyValueCodec::new(obj.unbind())),
        Some(_) | None => AppCodec::PlainValues,
    };
    Ok(AppCodeParts {
        tasks,
        database_steps,
        workflows,
        value_types,
        child_start,
        codec,
    })
}

/// Build `WorkflowCode` from Python's `workflows` dict (also used by `TestRuntime.deploy`).
///
/// A version whose key (`workflow_code_key`) or step limit (`segment_limit_of`)
/// the registry cannot hold is not registered: the check refuses its
/// declaration (`NAME_INVALID`, `VALUE_OUT_OF_BOUND`), so no engine runs it.
pub fn parse_workflow_code(
    workflows_dict: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<WorkflowCode> {
    let mut wf_code = WorkflowCode::new();
    let durables = req_list(workflows_dict, "durable")?;
    for item in durables.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("durable workflow entry must be dict"))?;
        let key = workflow_code_key(d)?;
        let limit = segment_limit_of(&req_number(d, "max_steps_per_segment")?);
        let (Some(key), Some(limit)) = (key, limit) else {
            continue;
        };
        let is_blocking = req_bool(d, "is_blocking")?;
        let callable = req_item(d, "body")?.unbind();
        let body: Arc<dyn DurableBody> = Arc::new(PyDurableBody {
            callable,
            is_blocking,
            loop_slot: loop_slot.clone(),
        });
        wf_code
            .register_durable(key, limit, body)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
    }
    let graphs = req_list(workflows_dict, "graphs")?;
    for item in graphs.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("graph workflow entry must be dict"))?;
        let Some(key) = workflow_code_key(d)? else {
            continue;
        };
        let callable = req_item(d, "builder")?.unbind();
        let builder = Arc::new(TextGraphBuilder(PyGraphTextBuilder {
            callable,
            loop_slot: loop_slot.clone(),
        }));
        wf_code
            .register_graph(&key, builder)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
    }
    Ok(wf_code)
}

/// Register one Python notice handler on an `EventHandlerSet`.
pub fn add_py_notice_handler(
    set: &mut EventHandlerSet,
    name: String,
    handler: Py<PyAny>,
) -> Result<(), EventHandlerRefused> {
    set.add_blocking::<FeedNotice>(name, move |notice: FeedNotice| {
        let wire = encode_event(&AnyEvent::FeedNotice(notice))
            .map_err(|e| HandlerError::new(format!("encode FeedNotice failed: {e}")))?;
        let json_text = serde_json::to_string(&wire)
            .map_err(|e| HandlerError::new(format!("serialize FeedNotice failed: {e}")))?;
        let outcome = Python::try_attach(|py| -> Result<(), String> {
            handler
                .bind(py)
                .call1((json_text,))
                .map(|_| ())
                .map_err(|e| format_py_err(py, &e))
        });
        match outcome {
            Some(Ok(())) => Ok(()),
            Some(Err(msg)) => Err(HandlerError::new(msg)),
            None => Err(HandlerError::new("Python interpreter shutting down")),
        }
    })
}

/// Build an `AsyncStandIn` for `TestRuntime.with_body`.
pub fn make_async_stand_in(callable: Py<PyAny>, loop_slot: EventLoopSlot) -> AsyncStandIn {
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let callable = Python::try_attach(|py| callable.clone_ref(py));
        let loop_slot = loop_slot.clone();
        Box::pin(async move {
            let Some(callable) = callable else {
                return StandInResult::Failed(StandInFailure {
                    error_code: "UNHANDLED_EXCEPTION".to_owned(),
                    error_message: Some("Python interpreter shutting down".to_owned()),
                    error_data: None,
                });
            };
            let input = view.input.clone();
            let attempt = CoreAttempt::from_view(handle, &view);
            match run_py_coro_on_loop(&loop_slot, move |py| {
                let py_attempt = Py::new(py, attempt)?;
                let py_input = PyBytes::new(py, &input);
                callable.bind(py).call1((py_attempt, py_input))
            })
            .await
            {
                Ok(result_obj) => Python::try_attach(|py| decode_stand_in_result(py, &result_obj))
                    .unwrap_or_else(|| stand_in_unhandled("Python interpreter shutting down")),
                Err(msg) => stand_in_unhandled(&msg),
            }
        })
    })
}

/// Build a `BlockingStandIn` for `TestRuntime.with_blocking_body`.
pub fn make_blocking_stand_in(callable: Py<PyAny>) -> BlockingStandIn {
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let input = view.input.clone();
        let attempt = CoreAttempt::from_view(handle, &view);
        Python::try_attach(|py| {
            let Ok(py_attempt) = Py::new(py, attempt) else {
                return stand_in_unhandled("failed to allocate CoreAttempt");
            };
            let py_input = PyBytes::new(py, &input);
            match callable.bind(py).call1((py_attempt, py_input)) {
                Ok(result_obj) => decode_stand_in_result(py, &result_obj.unbind()),
                Err(err) => stand_in_unhandled(&format_py_err(py, &err)),
            }
        })
        .unwrap_or_else(|| stand_in_unhandled("Python interpreter shutting down"))
    })
}

/// Build a `DatabaseStepStandIn` for `TestRuntime.with_database_step_body`.
pub fn make_db_step_stand_in(
    callable: Py<PyAny>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
) -> DatabaseStepStandIn {
    Arc::new(PyDatabaseStepBody {
        callable,
        is_blocking,
        loop_slot,
    })
}

/// The key of the code of the workflow version entry `d`, or none when the
/// registry cannot hold its name or its version.
///
/// The check refuses the declaration of such a version (`NAME_INVALID` for
/// the name, `VALUE_OUT_OF_BOUND` for a version outside 1 to 32,767) and
/// reads no code under a key it cannot build, so the body is not registered:
/// one cause, one problem, and never a raise here.
///
/// Errors: `ValueError` for an entry that is not shaped as the wire form.
fn workflow_code_key(d: &Bound<'_, PyDict>) -> PyResult<Option<WorkflowCodeKey>> {
    let name = RegisteredName::new(req_str(d, "workflow_name")?).ok();
    let version = registrable_version(&req_number(d, "version")?);
    Ok(name
        .zip(version)
        .map(|(name, version)| WorkflowCodeKey { name, version }))
}

/// The version number of a declared version when the registry can hold it
/// (1 to 32,767); none otherwise. Pure.
fn registrable_version(version: &DeclaredNumber) -> Option<WorkflowVersionNumber> {
    let narrow = i16::try_from(version.whole()?).ok()?;
    WorkflowVersionNumber::new(narrow).ok()
}

/// The step limit of the segments of a declared durable function version
/// when the registry can hold it (1 to `MAX_STEPS_PER_SEGMENT_MAXIMUM`);
/// none otherwise: the check refuses the declaration with
/// `VALUE_OUT_OF_BOUND` of `max_steps_per_segment`. Pure.
fn segment_limit_of(limit: &DeclaredNumber) -> Option<SegmentStepLimit> {
    let narrow = u32::try_from(limit.whole()?).ok()?;
    SegmentStepLimit::new(narrow).ok()
}

/// The bodies of the queued tasks of the `tasks` dict, each under its name.
///
/// A name that the task registry refuses (an empty name), or a name that has
/// a body already, gets no body and raises nothing: the check refuses the
/// declaration (`NAME_INVALID`, `TASK_NAME_REPEATED`) and reads no body under
/// such a name, so the cause is one problem of the check. The first body of
/// a name is its body.
///
/// Errors: `ValueError` for an entry that is not shaped as the wire form.
fn parse_task_bodies(
    dict: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<TaskRegistry> {
    let mut registry = TaskRegistry::new();
    for (k, v) in dict.iter() {
        let name: String = k.extract()?;
        let entry = v
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err(format!("tasks[{name}] must be dict")))?;
        let is_blocking = req_bool(entry, "is_blocking")?;
        let body = req_item(entry, "body")?.unbind();
        let registered = if is_blocking {
            RegisteredTask::Blocking {
                task: Arc::new(PyBlockingTask {
                    task_name: name.clone(),
                    callable: body,
                }),
                metadata: TaskMetadata::default(),
            }
        } else {
            RegisteredTask::Async {
                task: Arc::new(PyAsyncTask {
                    task_name: name.clone(),
                    callable: body,
                    loop_slot: loop_slot.clone(),
                }),
                metadata: TaskMetadata::default(),
            }
        };
        match registry.register(name, registered) {
            Ok(()) => {}
            // The check reports the name (`NAME_INVALID`) or its repeat
            // (`TASK_NAME_REPEATED`); the body is not registered.
            Err(
                TaskRegistrationRefused::NameEmpty
                | TaskRegistrationRefused::NameRegistered { .. },
            ) => {}
        }
    }
    Ok(registry)
}

/// The bodies of the database step tasks of the `database_steps` dict, each
/// under its name.
///
/// A name that a registered name cannot hold (empty, or above
/// `DEFINITION_NAME_MAX_BYTES`), or a name that has a body already, gets no
/// body and raises nothing: the check refuses the declaration
/// (`NAME_INVALID`, `TASK_NAME_REPEATED`) and reads no body under such a
/// name. The first body of a name is its body.
///
/// Errors: `ValueError` for an entry that is not shaped as the wire form.
fn parse_db_step_bodies(
    dict: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>> {
    let mut map = BTreeMap::new();
    for (k, v) in dict.iter() {
        let name_str: String = k.extract()?;
        let entry = v.cast::<PyDict>().map_err(|_| {
            PyValueError::new_err(format!("database_steps[{name_str}] must be dict"))
        })?;
        let is_blocking = req_bool(entry, "is_blocking")?;
        let callable = req_item(entry, "body")?.unbind();
        let name = match RegisteredName::new(name_str) {
            Ok(name) => name,
            // The check reports the name (`NAME_INVALID`); the body is not
            // registered.
            Err(RegisteredNameRefused::Empty | RegisteredNameRefused::AboveMaximum { .. }) => {
                continue
            }
        };
        let body: Arc<dyn DatabaseStepBody> = Arc::new(PyDatabaseStepBody {
            callable,
            is_blocking,
            loop_slot: loop_slot.clone(),
        });
        let _first_body = map.entry(name).or_insert(body);
    }
    Ok(map)
}

/// The stored value type checks of the `value_types` list. An entry whose
/// owner the registry cannot hold (a name or a version that the check
/// refuses) has no check: no value of that owner is stored.
fn parse_value_types(
    list: &Bound<'_, PyList>,
) -> PyResult<BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>> {
    let mut map = BTreeMap::new();
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("value_type entry must be dict"))?;
        let Some(owner) = value_owner(d)? else {
            continue;
        };
        let checker = req_item(d, "check")?.unbind();
        let _prev = map.insert(owner, Arc::new(PyStoredValueTypeCheck { checker }) as _);
    }
    Ok(map)
}

/// The owner of the value type entry `d`, or none when the registry cannot
/// hold its name or its version (see `workflow_code_key`).
///
/// Errors: `ValueError` for an entry that is not shaped as the wire form.
fn value_owner(d: &Bound<'_, PyDict>) -> PyResult<Option<StoredValueOwner>> {
    let name = RegisteredName::new(req_str(d, "name")?).ok();
    let kind = req_str(d, "kind")?;
    let owner = match kind.as_str() {
        "TASK_OUTCOME" => name.map(StoredValueOwner::TaskOutcome),
        "TASK_INPUT" => name.map(StoredValueOwner::TaskInput),
        "WORKFLOW_OUTCOME" => name
            .zip(registrable_version(&req_number(d, "version")?))
            .map(|(name, version)| StoredValueOwner::WorkflowOutcome { name, version }),
        "WORKFLOW_INPUT" => name
            .zip(registrable_version(&req_number(d, "version")?))
            .map(|(name, version)| StoredValueOwner::WorkflowInput { name, version }),
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown value_type kind {other:?}"
            )))
        }
    };
    Ok(owner)
}

pub(crate) fn parse_child_start_hooks(
    list: &Bound<'_, PyList>,
    loop_slot: &EventLoopSlot,
) -> PyResult<ChildStartHook> {
    if list.is_empty() {
        return Ok(ChildStartHook::NoHook);
    }
    let mut hooks = Vec::with_capacity(list.len());
    for item in list.iter() {
        let d = item
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err("child_start entry must be dict"))?;
        let name = req_str(d, "name")?;
        let is_blocking = req_bool(d, "is_blocking")?;
        let callable = req_item(d, "hook")?.unbind();
        let slot = loop_slot.clone();
        hooks.push(NamedChildStartHook {
            name,
            start: Box::new(move |facts: ChildStartFacts| -> ChildStartFuture {
                run_child_start_hook(callable, is_blocking, facts, slot)
            }),
        });
    }
    Ok(ChildStartHook::Run(hooks))
}

fn run_child_start_hook(
    callable: Py<PyAny>,
    is_blocking: bool,
    facts: ChildStartFacts,
    loop_slot: EventLoopSlot,
) -> ChildStartFuture {
    let kind_str = match facts {
        ChildStartFacts::Isolated => "ISOLATED",
        ChildStartFacts::SharedAsync { .. } => "SHARED_ASYNC",
        ChildStartFacts::SharedThread { .. } => "SHARED_THREAD",
        ChildStartFacts::Handler => "HANDLER",
    };
    if is_blocking {
        return Box::pin(async move {
            let joined = tokio::task::spawn_blocking(move || {
                Python::try_attach(|py| {
                    callable
                        .bind(py)
                        .call1((kind_str,))
                        .map(|_| ())
                        .map_err(|e| format_py_err(py, &e))
                })
                .unwrap_or_else(|| Err("Python interpreter shutting down".to_owned()))
            })
            .await;
            match joined {
                Ok(Ok(())) => Ok(()),
                Ok(Err(cause)) => Err(ChildHookFailure { cause }),
                Err(join_err) => Err(ChildHookFailure {
                    cause: join_err.to_string(),
                }),
            }
        });
    }
    Box::pin(async move {
        match run_py_coro_on_loop(&loop_slot, move |py| callable.bind(py).call1((kind_str,))).await
        {
            Ok(_) => Ok(()),
            Err(cause) => Err(ChildHookFailure { cause }),
        }
    })
}

/// A coroutine whose every step holds the host loop for one run. The loop
/// of the host runs the steps of all its coroutines on one thread; the core
/// names the run that holds the loop when the loop does not turn.
#[pyclass(module = "horsies._core", name = "_HeldCoroutine", frozen)]
struct HeldCoroutine {
    coroutine: Py<PyAny>,
    host_loop: Arc<HostLoop>,
    task_id: Uuid,
}

impl HeldCoroutine {
    /// One step of the inner coroutine, held for the run; released also
    /// when the step raises.
    fn step<'py>(
        &self,
        py: Python<'py>,
        method: &str,
        arguments: Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.host_loop.hold(self.task_id);
        let stepped = self.coroutine.bind(py).call_method1(method, arguments);
        self.host_loop.release();
        stepped
    }
}

#[pymethods]
impl HeldCoroutine {
    fn send<'py>(&self, py: Python<'py>, value: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        self.step(py, "send", PyTuple::new(py, [value])?)
    }

    #[pyo3(signature = (*arguments))]
    fn throw<'py>(
        &self,
        py: Python<'py>,
        arguments: Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.step(py, "throw", arguments)
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.step(py, "close", PyTuple::empty(py))
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[getter]
    fn __name__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.coroutine.bind(py).getattr("__name__")
    }

    #[getter]
    fn __qualname__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.coroutine.bind(py).getattr("__qualname__")
    }
}

struct PyAsyncTask {
    task_name: String,
    callable: Py<PyAny>,
    loop_slot: EventLoopSlot,
}

impl AsyncTaskFn for PyAsyncTask {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move {
            let Ok(attempt_handle) = current_attempt() else {
                return task_unhandled("no AttemptHandle in task scope");
            };
            let scope = run_task_attempt().ok();
            let held_run = scope.as_ref().map(|attempt| attempt.task_id());
            let cancel_signal = run_cancel_signal().ok();
            let stop_slot = StopSlot::default();
            let attempt = CoreAttempt::from_scope(
                attempt_handle,
                self.task_name.clone(),
                scope,
                cancel_signal.clone(),
                stop_slot.clone(),
            );
            let Some(callable) = Python::try_attach(|py| self.callable.clone_ref(py)) else {
                return task_unhandled("Python interpreter shutting down");
            };
            let loop_slot = self.loop_slot.clone();
            let mut body_fut = Box::pin(run_py_coro_on_loop(&self.loop_slot, move |py| {
                let py_attempt = Py::new(py, attempt)?;
                let py_input = PyBytes::new(py, &input);
                let coroutine = callable.bind(py).call1((py_attempt, py_input))?;
                match held_run {
                    Some(task_id) => loop_slot.coroutine_of_run(coroutine, task_id),
                    None => Ok(coroutine),
                }
            }));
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
                Ok(obj) => Python::try_attach(|py| decode_raw_task_result(py, &obj))
                    .unwrap_or_else(|| task_unhandled("Python interpreter shutting down")),
                Err(msg) => task_unhandled(&msg),
            }
        })
    }
}

struct PyBlockingTask {
    task_name: String,
    callable: Py<PyAny>,
}

impl BlockingTaskFn for PyBlockingTask {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let Ok(attempt_handle) = current_attempt() else {
            return task_unhandled("no AttemptHandle in blocking task scope");
        };
        let scope = run_task_attempt().ok();
        let cancel_signal = run_cancel_signal().ok();
        let attempt = CoreAttempt::from_scope(
            attempt_handle,
            self.task_name.clone(),
            scope,
            cancel_signal,
            StopSlot::default(),
        );
        Python::try_attach(|py| {
            let Ok(py_attempt) = Py::new(py, attempt) else {
                return task_unhandled("failed to allocate CoreAttempt");
            };
            let py_input = PyBytes::new(py, args);
            match self.callable.bind(py).call1((py_attempt, py_input)) {
                Ok(obj) => decode_raw_task_result(py, &obj.unbind()),
                Err(err) => task_unhandled(&format_py_err(py, &err)),
            }
        })
        .unwrap_or_else(|| task_unhandled("Python interpreter shutting down"))
    }
}

struct PyDatabaseStepBody {
    callable: Py<PyAny>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
}

impl DatabaseStepBody for PyDatabaseStepBody {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let callable = Python::try_attach(|py| self.callable.clone_ref(py));
        let is_blocking = self.is_blocking;
        let loop_slot = self.loop_slot.clone();
        Box::pin(async move {
            let Some(callable) = callable else {
                return Err(DatabaseStepBodyError::Unhandled(
                    "Python interpreter shutting down".to_owned(),
                ));
            };
            let (step_tx, mut stmt_rx) = CoreStepTx::pair();
            let host_fut: Pin<Box<dyn Future<Output = Result<Py<PyAny>, String>> + Send>> =
                if is_blocking {
                    Box::pin(async move {
                        let joined = tokio::task::spawn_blocking(move || {
                            Python::try_attach(|py| {
                                let py_tx =
                                    Py::new(py, step_tx).map_err(|e| format_py_err(py, &e))?;
                                let py_input = PyBytes::new(py, &plain_input);
                                callable
                                    .bind(py)
                                    .call1((py_tx, py_input))
                                    .map(Bound::unbind)
                                    .map_err(|e| format_py_err(py, &e))
                            })
                            .unwrap_or_else(|| Err("Python interpreter shutting down".to_owned()))
                        })
                        .await;
                        match joined {
                            Ok(res) => res,
                            Err(e) => Err(e.to_string()),
                        }
                    })
                } else {
                    Box::pin(run_py_coro_on_loop(&loop_slot, move |py| {
                        let py_tx = Py::new(py, step_tx)?;
                        let py_input = PyBytes::new(py, &plain_input);
                        callable.bind(py).call1((py_tx, py_input))
                    }))
                };
            let mut host_fut = host_fut;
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
                                Box::pin(tx.run_caller_wire(call, ClientFamily::Python)).await;
                            let _ignored = reply.send(wire_reply);
                        }
                        None => break host_fut.await,
                    }
                }
            };
            match raw_outcome {
                Ok(obj) => {
                    Python::try_attach(|py| decode_db_step_result(py, &obj)).unwrap_or_else(|| {
                        Err(DatabaseStepBodyError::Unhandled(
                            "Python interpreter shutting down".to_owned(),
                        ))
                    })
                }
                Err(msg) => Err(DatabaseStepBodyError::Unhandled(msg)),
            }
        })
    }
}

struct PyDurableBody {
    callable: Py<PyAny>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
}

impl DurableBody for PyDurableBody {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let callable = Python::try_attach(|py| self.callable.clone_ref(py));
        let is_blocking = self.is_blocking;
        let loop_slot = self.loop_slot.clone();
        Box::pin(async move {
            let Some(callable) = callable else {
                return context
                    .settle_body_end(HostBodyEnd::Raised {
                        error_type: BoundedText::new("RuntimeError"),
                        message: BoundedText::new("Python interpreter shutting down"),
                    })
                    .await;
            };
            let py_ctx = CoreDurableContext::new(context.clone());
            let end = if is_blocking {
                let joined = tokio::task::spawn_blocking(move || {
                    Python::try_attach(|py| {
                        let Ok(ctx_obj) = Py::new(py, py_ctx) else {
                            return HostBodyEnd::Raised {
                                error_type: BoundedText::new("RuntimeError"),
                                message: BoundedText::new("failed to allocate CoreDurableContext"),
                            };
                        };
                        match callable.bind(py).call1((ctx_obj,)) {
                            Ok(obj) => decode_durable_body_end(py, &obj.unbind()),
                            Err(err) => classify_durable_py_err(py, &err),
                        }
                    })
                    .unwrap_or_else(|| HostBodyEnd::Raised {
                        error_type: BoundedText::new("RuntimeError"),
                        message: BoundedText::new("Python interpreter shutting down"),
                    })
                })
                .await;
                match joined {
                    Ok(end) => end,
                    Err(e) => HostBodyEnd::Raised {
                        error_type: BoundedText::new("RuntimeError"),
                        message: BoundedText::new(&e.to_string()),
                    },
                }
            } else {
                match run_py_coro_on_loop(&loop_slot, move |py| {
                    let ctx_obj = Py::new(py, py_ctx)?;
                    callable.bind(py).call1((ctx_obj,))
                })
                .await
                {
                    Ok(obj) => Python::try_attach(|py| decode_durable_body_end(py, &obj))
                        .unwrap_or_else(|| HostBodyEnd::Raised {
                            error_type: BoundedText::new("RuntimeError"),
                            message: BoundedText::new("Python interpreter shutting down"),
                        }),
                    Err(msg) => HostBodyEnd::Raised {
                        error_type: BoundedText::new("Exception"),
                        message: BoundedText::new(&msg),
                    },
                }
            };
            context.settle_body_end(end).await
        })
    }
}

struct PyGraphTextBuilder {
    callable: Py<PyAny>,
    loop_slot: EventLoopSlot,
}

impl GraphTextBuilder for PyGraphTextBuilder {
    fn build_text<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        let plain_input = ctx.plain_input.clone();
        let workflow_name = ctx.workflow_name.clone();
        let version = ctx.version;
        let callable = Python::try_attach(|py| self.callable.clone_ref(py));
        let loop_slot = self.loop_slot.clone();
        Box::pin(async move {
            let Some(callable) = callable else {
                return Err(GraphBuildUserError::new("Python interpreter shutting down"));
            };
            let plain_bytes = plain_input.unwrap_or_default();
            let joined = tokio::task::spawn_blocking(move || {
                Python::try_attach(|py| -> Result<String, String> {
                    let py_input = PyBytes::new(py, &plain_bytes);
                    let result = callable
                        .bind(py)
                        .call1((workflow_name, version, py_input))
                        .map_err(|e| format_py_err(py, &e))?;
                    result
                        .extract::<String>()
                        .map_err(|e| format_py_err(py, &e))
                })
                .unwrap_or_else(|| Err("Python interpreter shutting down".to_owned()))
            })
            .await;
            let _ = loop_slot;
            match joined {
                Ok(Ok(json_text)) => Ok(json_text),
                Ok(Err(msg)) => Err(GraphBuildUserError::new(msg)),
                Err(e) => Err(GraphBuildUserError::new(e.to_string())),
            }
        })
    }
}

struct PyStoredValueTypeCheck {
    checker: Py<PyAny>,
}

impl StoredValueTypeCheck for PyStoredValueTypeCheck {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        with_host_callback_mark(|| {
            let outcome = Python::try_attach(|py| -> Result<(), String> {
                let bytes_arg = PyBytes::new(py, stored);
                let res = self
                    .checker
                    .bind(py)
                    .call1((bytes_arg,))
                    .map_err(|e| format_py_err(py, &e))?;
                if res.is_none() {
                    return Ok(());
                }
                let detail: String = res
                    .extract()
                    .unwrap_or_else(|_| "stored value type mismatch".to_owned());
                Err(detail)
            });
            match outcome {
                Some(Ok(())) => Ok(()),
                Some(Err(detail)) => Err(TypeMismatch {
                    detail: CheckText::new(&detail),
                }),
                None => Err(TypeMismatch {
                    detail: CheckText::new("Python interpreter shutting down"),
                }),
            }
        })
    }
}

type PyReplySlot = Arc<Mutex<Option<oneshot::Sender<Result<Py<PyAny>, String>>>>>;
type CoroFactory = Box<dyn for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send>;

/// Bridge task completion callback for Python coroutines scheduled onto the host loop.
#[pyclass(module = "horsies._core", name = "_PyCoroDone", frozen)]
struct PyCoroDone {
    reply: PyReplySlot,
}

#[pymethods]
impl PyCoroDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let Some(tx) = self
            .reply
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        if task
            .call_method0("cancelled")
            .and_then(|v| v.is_truthy())
            .unwrap_or(false)
        {
            let _ignored = tx.send(Err("CancelledError: task cancelled".to_owned()));
            return Ok(());
        }
        match task.call_method0("exception") {
            Ok(exc) if !exc.is_none() => {
                let ty_name = exc
                    .get_type()
                    .name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| "BaseException".to_owned());
                let msg = exc
                    .str()
                    .map(|s| s.to_string_lossy().into_owned())
                    .unwrap_or_default();
                let _ignored = tx.send(Err(format!("{ty_name}: {msg}")));
                return Ok(());
            }
            Ok(_) => {}
            Err(err) => {
                let _ignored = tx.send(Err(format_py_err(py, &err)));
                return Ok(());
            }
        }
        match task.call_method0("result") {
            Ok(val) => {
                let _ignored = tx.send(Ok(val.unbind()));
            }
            Err(err) => {
                let _ignored = tx.send(Err(format_py_err(py, &err)));
            }
        }
        Ok(())
    }
}

/// Starter posted via `loop.call_soon_threadsafe` to run a coroutine inside a
/// fresh `contextvars.copy_context()` on the host asyncio event loop.
#[pyclass(module = "horsies._core", name = "_PyCoroStart", frozen)]
struct PyCoroStart {
    event_loop: Py<PyAny>,
    make_coro: Mutex<Option<CoroFactory>>,
    task_holder: Arc<Mutex<Option<Py<PyAny>>>>,
    reply: PyReplySlot,
}

#[pymethods]
impl PyCoroStart {
    /// Start the coroutine. A panic of the start (a defect of the factory
    /// that builds the coroutine) is caught and answered on the reply slot
    /// as the defect, with its subject and cause: it never unwinds into the
    /// loop, where the awaiting core call would wait forever.
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.start(py)))
        {
            let defect = crate::defect::panic_to_defect(
                payload,
                horsies_core::refusal::CoreComponent::HostCallback,
            );
            finish_coro_err(
                &self.reply,
                format!(
                    "HorsiesDefect: {}: {}",
                    defect.subject.text(),
                    defect.cause.text()
                ),
            );
        }
        Ok(())
    }
}

impl PyCoroStart {
    /// The body of [`PyCoroStart::__call__`]: every failure is answered on
    /// the reply slot.
    fn start(&self, py: Python<'_>) {
        let Some(make) = self
            .make_coro
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let coro = match make(py) {
            Ok(c) => c,
            Err(err) => {
                finish_coro_err(&self.reply, format_py_err(py, &err));
                return;
            }
        };
        let ctx_mod = match py.import("contextvars") {
            Ok(m) => m,
            Err(err) => {
                finish_coro_err(&self.reply, format_py_err(py, &err));
                return;
            }
        };
        let fresh_ctx = match ctx_mod.call_method0("copy_context") {
            Ok(c) => c,
            Err(err) => {
                finish_coro_err(&self.reply, format_py_err(py, &err));
                return;
            }
        };
        let kwargs = PyDict::new(py);
        if let Err(err) = kwargs.set_item("context", fresh_ctx) {
            finish_coro_err(&self.reply, format_py_err(py, &err));
            return;
        }
        let task = match self
            .event_loop
            .bind(py)
            .call_method("create_task", (coro,), Some(&kwargs))
        {
            Ok(t) => t,
            Err(err) => {
                finish_coro_err(&self.reply, format_py_err(py, &err));
                return;
            }
        };
        *self
            .task_holder
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(task.clone().unbind());
        let done = PyCoroDone {
            reply: Arc::clone(&self.reply),
        };
        if let Err(err) = task.call_method1("add_done_callback", (done,)) {
            finish_coro_err(&self.reply, format_py_err(py, &err));
        }
    }
}

/// Cancels an in-flight asyncio Task if the Rust future driving it is dropped.
struct TaskCancelGuard {
    event_loop: Option<Py<PyAny>>,
    task_holder: Arc<Mutex<Option<Py<PyAny>>>>,
    done: bool,
}

impl Drop for TaskCancelGuard {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let Some(event_loop) = self.event_loop.take() else {
            return;
        };
        let task = self
            .task_holder
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = Python::try_attach(|py| {
                if let Ok(cancel_fn) = task.bind(py).getattr("cancel") {
                    let _ = event_loop
                        .bind(py)
                        .call_method1("call_soon_threadsafe", (cancel_fn,));
                }
            });
        }
    }
}

/// Schedule a coroutine factory onto `loop_slot`'s asyncio event loop inside a
/// fresh `contextvars.copy_context()` and await its outcome.
async fn run_py_coro_on_loop<F>(
    loop_slot: &EventLoopSlot,
    make_coro: F,
) -> Result<Py<PyAny>, String>
where
    F: for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    let reply = Arc::new(Mutex::new(Some(tx)));
    let task_holder = Arc::new(Mutex::new(None));
    let mut cancel_guard = TaskCancelGuard {
        event_loop: None,
        task_holder: Arc::clone(&task_holder),
        done: false,
    };
    let scheduled = Python::try_attach(|py| -> Result<Option<Py<PyAny>>, String> {
        let Some(ev_loop) = loop_slot.get(py) else {
            return Ok(None);
        };
        let ev_copy = ev_loop.clone_ref(py);
        let starter = PyCoroStart {
            event_loop: ev_loop.clone_ref(py),
            make_coro: Mutex::new(Some(Box::new(make_coro))),
            task_holder: Arc::clone(&task_holder),
            reply: Arc::clone(&reply),
        };
        ev_loop
            .bind(py)
            .call_method1("call_soon_threadsafe", (starter,))
            .map_err(|e| format_py_err(py, &e))?;
        Ok(Some(ev_copy))
    });
    // The callbacks hold the only senders from here: when one of them ends
    // without an answer, the sender is dropped and the wait below ends.
    drop(reply);
    match scheduled {
        Some(Ok(Some(ev_loop))) => {
            cancel_guard.event_loop = Some(ev_loop);
            let res = rx
                .await
                .unwrap_or_else(|_| Err("asyncio task channel dropped without result".to_owned()));
            cancel_guard.done = true;
            res
        }
        Some(Ok(None)) => Err("no asyncio event loop registered for async host body".to_owned()),
        Some(Err(msg)) => Err(msg),
        None => Err("Python interpreter shutting down".to_owned()),
    }
}

fn finish_coro_err(reply: &PyReplySlot, msg: String) {
    if let Some(tx) = reply.lock().unwrap_or_else(PoisonError::into_inner).take() {
        let _ignored = tx.send(Err(msg));
    }
}

/// The end that the core builds for a body outcome: a failed outcome the body never looked at
/// or returned, or a Maybe outcome the body never looked at.
/// The core gives the code and the message, so the three clients end the same way.
enum BodyOutcomeEnd {
    NeverLookedAt(UnhandledFailedOutcome),
    MaybeNeverLookedAt(UnhandledMaybeOutcome),
    Returned(ReturnedFailedOutcome),
}

impl BodyOutcomeEnd {
    fn code(&self) -> horsies_core::catalog::BuiltInCode {
        match self {
            Self::NeverLookedAt(_) => horsies_core::catalog::BuiltInCode::UnhandledFailedOutcome,
            Self::MaybeNeverLookedAt(_) => {
                horsies_core::catalog::BuiltInCode::UnhandledMaybeOutcome
            }
            Self::Returned(_) => horsies_core::catalog::BuiltInCode::FailedOutcomeReturned,
        }
    }

    fn message(&self) -> String {
        match self {
            Self::NeverLookedAt(end) => end.message(),
            Self::MaybeNeverLookedAt(end) => end.message(),
            Self::Returned(end) => end.message(),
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

/// Reads the dict of a body end of kind `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`, or
/// `FAILED_OUTCOME_RETURNED`. A name that the core refuses (empty, over the bound) and any other
/// kind are an `Err` with the reason as text.
fn parse_body_outcome_end(kind: &str, d: &Bound<'_, PyDict>) -> Result<BodyOutcomeEnd, String> {
    match kind {
        "UNHANDLED_FAILED_OUTCOME" => UnhandledFailedOutcome::new(
            &req_str(d, "call").unwrap_or_default(),
            &req_str(d, "outcome").unwrap_or_default(),
        )
        .map(BodyOutcomeEnd::NeverLookedAt)
        .map_err(|refused| refused.to_string()),
        "UNHANDLED_MAYBE_OUTCOME" => UnhandledMaybeOutcome::new(
            &req_str(d, "call").unwrap_or_default(),
            &req_str(d, "outcome").unwrap_or_default(),
        )
        .map(BodyOutcomeEnd::MaybeNeverLookedAt)
        .map_err(|refused| refused.to_string()),
        "FAILED_OUTCOME_RETURNED" => ReturnedFailedOutcome::new(
            &req_str(d, "call").unwrap_or_default(),
            &req_str(d, "outcome").unwrap_or_default(),
            &req_str(d, "reason_code").unwrap_or_default(),
        )
        .map(BodyOutcomeEnd::Returned)
        .map_err(|refused| refused.to_string()),
        other => Err(format!("{other:?} is not the kind of a body outcome end")),
    }
}

fn decode_raw_task_result(py: Python<'_>, obj: &Py<PyAny>) -> RawTaskResult {
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return task_unhandled("task runner wrapper must return dict");
    };
    let Ok(kind) = req_str(d, "kind") else {
        return task_unhandled("task runner result missing 'kind'");
    };
    match kind.as_str() {
        "OK" => match d.get_item("output").ok().flatten() {
            Some(val) => match val.cast::<PyBytes>() {
                Ok(b) => RawTaskResult::Ok(ResultBlocks::from_vec(b.as_bytes().to_vec())),
                Err(_) => task_unhandled("task runner OK output must be bytes"),
            },
            None => task_unhandled("task runner OK missing 'output'"),
        },
        "DECLARED_ERROR" => {
            let code = req_str(d, "error_code").unwrap_or_default();
            let message = d
                .get_item("error_message")
                .ok()
                .flatten()
                .and_then(|v| v.extract::<Option<String>>().ok())
                .flatten();
            let data = d
                .get_item("error_data")
                .ok()
                .flatten()
                .and_then(|v| v.cast::<PyBytes>().ok().map(|b| b.as_bytes().to_vec()))
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|s| JsonText::parse(&s).ok());
            if let Some(built_in) = horsies_core::catalog::BuiltInCode::from_str_code(&code) {
                return body_built_in_end(built_in, message);
            }
            match CustomCode::parse(code) {
                Ok(custom) => RawTaskResult::Err(TaskError {
                    exception: None,
                    error_code: TaskErrorCode::Custom(custom),
                    data,
                    message,
                    kind: TaskErrorKind::Plain,
                }),
                Err(refused) => task_unhandled(&format!("invalid custom error code: {refused}")),
            }
        }
        "UNHANDLED" => {
            let msg = req_str(d, "message").unwrap_or_else(|_| "unhandled exception".to_owned());
            task_unhandled(&msg)
        }
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED") => match parse_body_outcome_end(failed_outcome, d) {
            Ok(end) => RawTaskResult::Err(end.into_task_error()),
            Err(refused) => task_unhandled(&refused),
        },
        other => task_unhandled(&format!("unknown task runner result kind {other:?}")),
    }
}

fn decode_stand_in_result(py: Python<'_>, obj: &Py<PyAny>) -> StandInResult {
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return stand_in_unhandled("stand-in wrapper must return dict");
    };
    let Ok(kind) = req_str(d, "kind") else {
        return stand_in_unhandled("stand-in result missing 'kind'");
    };
    match kind.as_str() {
        "OK" => match d.get_item("output").ok().flatten() {
            Some(val) => match val.cast::<PyBytes>() {
                Ok(b) => StandInResult::Completed(b.as_bytes().to_vec()),
                Err(_) => stand_in_unhandled("stand-in OK output must be bytes"),
            },
            None => stand_in_unhandled("stand-in OK missing 'output'"),
        },
        "DECLARED_ERROR" => StandInResult::Failed(StandInFailure {
            error_code: req_str(d, "error_code").unwrap_or_default(),
            error_message: d
                .get_item("error_message")
                .ok()
                .flatten()
                .and_then(|v| v.extract::<Option<String>>().ok())
                .flatten(),
            error_data: d
                .get_item("error_data")
                .ok()
                .flatten()
                .and_then(|v| v.cast::<PyBytes>().ok().map(|b| b.as_bytes().to_vec())),
        }),
        "UNHANDLED" => {
            let msg = req_str(d, "message").unwrap_or_else(|_| "unhandled exception".to_owned());
            stand_in_unhandled(&msg)
        }
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED") => match parse_body_outcome_end(failed_outcome, d) {
            Ok(end) => StandInResult::Failed(StandInFailure {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: None,
            }),
            Err(refused) => stand_in_unhandled(&refused),
        },
        other => stand_in_unhandled(&format!("unknown stand-in result kind {other:?}")),
    }
}

fn decode_db_step_result(
    py: Python<'_>,
    obj: &Py<PyAny>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return Err(DatabaseStepBodyError::Unhandled(
            "database step wrapper must return dict".to_owned(),
        ));
    };
    let Ok(kind) = req_str(d, "kind") else {
        return Err(DatabaseStepBodyError::Unhandled(
            "database step result missing 'kind'".to_owned(),
        ));
    };
    match kind.as_str() {
        "OK" => match d.get_item("output").ok().flatten() {
            Some(val) => match val.cast::<PyBytes>() {
                Ok(b) => Ok(b.as_bytes().to_vec()),
                Err(_) => Err(DatabaseStepBodyError::Unhandled(
                    "database step OK output must be bytes".to_owned(),
                )),
            },
            None => Err(DatabaseStepBodyError::Unhandled(
                "database step OK missing 'output'".to_owned(),
            )),
        },
        "DECLARED_ERROR" => Err(DatabaseStepBodyError::Declared {
            error_code: req_str(d, "error_code").unwrap_or_default(),
            error_message: d
                .get_item("error_message")
                .ok()
                .flatten()
                .and_then(|v| v.extract::<Option<String>>().ok())
                .flatten(),
            error_data: d
                .get_item("error_data")
                .ok()
                .flatten()
                .and_then(|v| v.cast::<PyBytes>().ok().map(|b| b.as_bytes().to_vec())),
        }),
        "UNHANDLED" => Err(DatabaseStepBodyError::Unhandled(
            req_str(d, "message").unwrap_or_else(|_| "database step raised".to_owned()),
        )),
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED") => match parse_body_outcome_end(failed_outcome, d) {
            Ok(end) => Err(DatabaseStepBodyError::Declared {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: None,
            }),
            Err(refused) => Err(DatabaseStepBodyError::Unhandled(refused)),
        },
        other => Err(DatabaseStepBodyError::Unhandled(format!(
            "unknown database step result kind {other:?}"
        ))),
    }
}

fn opt_py_bytes(d: &Bound<'_, PyDict>, key: &str) -> Option<Vec<u8>> {
    d.get_item(key)
        .ok()
        .flatten()
        .and_then(|v| v.cast::<PyBytes>().ok().map(|b| b.as_bytes().to_vec()))
}

fn decode_durable_returned(kind: &str, d: &Bound<'_, PyDict>) -> HostBodyEnd {
    match kind {
        "COMPLETED" => HostBodyEnd::Returned(DurableBodyResult::Completed(
            opt_py_bytes(d, "output").unwrap_or_default(),
        )),
        "FAILED" => {
            let error_code = req_str(d, "error_code").unwrap_or_default();
            let error_message = d
                .get_item("error_message")
                .ok()
                .flatten()
                .and_then(|v| v.extract::<Option<String>>().ok())
                .flatten();
            HostBodyEnd::Returned(DurableBodyResult::Failed {
                error_code,
                error_message,
                error_data: opt_py_bytes(d, "error_data"),
            })
        }
        "NEW_SEGMENT" => {
            let carry_bytes = opt_py_bytes(d, "carry").unwrap_or_default();
            let target_version = d
                .get_item("target_version")
                .ok()
                .flatten()
                .and_then(|v| v.extract::<Option<i16>>().ok())
                .flatten();
            HostBodyEnd::Returned(DurableBodyResult::NewSegment {
                carry_bytes,
                target_version,
            })
        }
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED") => match parse_body_outcome_end(failed_outcome, d) {
            Ok(end) => HostBodyEnd::Returned(end.into_body_result()),
            Err(refused) => HostBodyEnd::Raised {
                error_type: BoundedText::new("ValueError"),
                message: BoundedText::new(&refused),
            },
        },
        "YIELD" => HostBodyEnd::Returned(DurableBodyResult::Yield),
        "CANCELLED_BY_END_REQUEST" => {
            let command_id_str = req_str(d, "command_id").unwrap_or_default();
            match Uuid::parse_str(&command_id_str) {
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
                Err(e) => HostBodyEnd::Raised {
                    error_type: BoundedText::new("ValueError"),
                    message: BoundedText::new(&format!("invalid command_id: {e}")),
                },
            }
        }
        other => HostBodyEnd::Raised {
            error_type: BoundedText::new("ValueError"),
            message: BoundedText::new(&format!("unknown durable body result kind {other:?}")),
        },
    }
}

fn decode_durable_body_end(py: Python<'_>, obj: &Py<PyAny>) -> HostBodyEnd {
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return HostBodyEnd::Raised {
            error_type: BoundedText::new("TypeError"),
            message: BoundedText::new("durable body runner must return dict"),
        };
    };
    let Ok(kind) = req_str(d, "kind") else {
        return HostBodyEnd::Raised {
            error_type: BoundedText::new("ValueError"),
            message: BoundedText::new("durable body result missing 'kind'"),
        };
    };
    match kind.as_str() {
        "SUSPENDED" => HostBodyEnd::Suspended,
        "RAISED" => HostBodyEnd::Raised {
            error_type: BoundedText::new(
                &req_str(d, "error_type").unwrap_or_else(|_| "Exception".to_owned()),
            ),
            message: BoundedText::new(&req_str(d, "message").unwrap_or_default()),
        },
        other => decode_durable_returned(other, d),
    }
}

fn classify_durable_py_err(py: Python<'_>, err: &PyErr) -> HostBodyEnd {
    let ty_name = err
        .get_type(py)
        .name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "Exception".to_owned());
    if ty_name == "_HorsiesSuspend" {
        return HostBodyEnd::Suspended;
    }
    let msg = err
        .value(py)
        .str()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    HostBodyEnd::Raised {
        error_type: BoundedText::new(&ty_name),
        message: BoundedText::new(&msg),
    }
}

/// The end of a body that names a built-in code in its `DECLARED_ERROR` answer: the core decides it
/// (`task_body_built_in_end`). The client's own encoder always names the message of such an end; none is a
/// client defect.
fn body_built_in_end(
    code: horsies_core::catalog::BuiltInCode,
    message: Option<String>,
) -> RawTaskResult {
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
        error_code: TaskErrorCode::BuiltIn(horsies_core::host::BuiltInTaskCode::Operational(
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

fn format_py_err(py: Python<'_>, err: &PyErr) -> String {
    let ty = err
        .get_type(py)
        .name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "Exception".to_owned());
    let msg = err
        .value(py)
        .str()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    format!("{ty}: {msg}")
}
