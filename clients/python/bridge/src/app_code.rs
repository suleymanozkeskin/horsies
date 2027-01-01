//! Host code registry (`AppCodeParts`) bridging Python task bodies, database
//! step bodies, durable bodies, graph builders, stored value type checks,
//! child start hooks, notice handlers, and `TestRuntime` stand-ins to
//! `perennial-core`.
//!
//! Async Python bodies go to the host's `asyncio` event loop through its queue
//! ([`LoopArrivals`]) and start in a new `contextvars.Context`, so a body sees no
//! context variable of other code of the loop. The thread of the loop also reads
//! what they return: a thread of the core takes no GIL for them. Blocking bodies
//! run directly on the core seat / blocking thread, attached by [`thread_state`]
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
use std::sync::{Arc, Mutex, PoisonError, Weak};

use perennial_core::check::{CheckText, DeclaredNumber};
use perennial_core::client::{AttemptHandle, ClientFamily, HeldFence};
use perennial_core::events::{encode_event, AnyEvent, FeedNotice};
use perennial_core::frame_protocol::note_a_body_began;
use perennial_core::host::step_statements::run_step_statement;
use perennial_core::host::HostLoop;
use perennial_core::host::{
    current_attempt, current_run, refused_return, returned_step_output, returned_workflow_output,
    run_cancel_signal, run_task_attempt, with_host_callback_mark, AppCodeParts, AppCodec,
    AsyncBodyStart, AsyncTaskFn, BlockingTaskFn, ChildHookFailure, ChildStartFacts,
    ChildStartFuture, ChildStartHook, ClientEnd, CustomCode, DatabaseStepBody,
    DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody, DurableBodyFuture,
    DurableBodyResult, DurableContextHandle, EndAboveStoredMaximum, EndRunCancelled,
    EventHandlerRefused, EventHandlerSet, GraphBuildContext, GraphBuildUserError,
    GraphInputUnreadable, GraphTextBuilder, GraphTextFailure, GraphTextFuture, HandlerError,
    HostBodyEnd, HostWait, HostWork, HostWorkRefused, NamedChildStartHook, OperationalCode,
    RawTaskResult, RegisteredTask, ResultBlocks, ReturnedFailedOutcome, RunHandleRefused,
    StoredValueOwner, StoredValueTypeCheck, TaskError, TaskErrorCode, TaskErrorKind, TaskMetadata,
    TaskRegistrationRefused, TaskRegistry, TextGraphBuilder, TypeMismatch, UnhandledFailedOutcome,
    UnhandledMaybeOutcome, UnreadableRecord, WorkflowCode, WorkflowCodeKey, WorkflowVersionNumber,
};
use perennial_core::operations::CallOrigin;
use perennial_core::refusal::{BoundedText, RegisteredName, RegisteredNameRefused};
use perennial_core::testing::{
    AsyncStandIn, AttemptView, BlockingStandIn, DatabaseStepStandIn, StandInFailure, StandInResult,
};
use perennial_core::values::JsonText;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::attempt::CoreAttempt;
use crate::bridge::completion_queue::{LoopArrival, LoopArrivals};
use crate::durable_context::{CoreDurableContext, CoreStepTx, StepTxMsg};
use crate::loop_occupant::{mark_context, LoopHolder, LoopOccupant, LoopWatch};
use crate::loop_turns::{turns_of, LoopStep, TurnUse};
use crate::parse_config::{req_bool, req_dict, req_item, req_list, req_str};
use crate::parse_definitions::req_number;
use crate::run_tasks::{cancel_on_loop, Piece, RunTasks};
use crate::thread_state::{attach, call_app_code, new_context};
use crate::value_codec::PyValueCodec;

/// The way to the active `asyncio` event loop of the host thread, for the threads
/// of the core.
#[derive(Clone, Default)]
pub struct EventLoopSlot {
    arrivals: Arc<Mutex<Option<LoopArrivals>>>,
    watch: LoopWatch,
}

impl EventLoopSlot {
    /// A slot whose loop the core watches through `host_loop`, and reaches through
    /// `arrivals`.
    pub(crate) fn watched(host_loop: Arc<HostLoop>, arrivals: Option<LoopArrivals>) -> Self {
        Self {
            arrivals: Arc::new(Mutex::new(arrivals)),
            watch: LoopWatch::Watched(host_loop),
        }
    }

    /// Whether the core watches the loop of the slot.
    fn watch(&self) -> LoopWatch {
        self.watch.clone()
    }

    /// Keep `event_loop` in place of the loop of an earlier call. On the thread of
    /// `event_loop`, or before it runs.
    ///
    /// Errors: as [`LoopArrivals::of`]; the slot keeps the loop that it had.
    pub fn set(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<()> {
        if self
            .arrivals()
            .is_some_and(|known| known.lead_to(event_loop))
        {
            return Ok(());
        }
        let arrivals = LoopArrivals::of(event_loop)?;
        let earlier = self.lock().replace(arrivals);
        // After the lock is free: starts that wait there hold code of the app, and its
        // drop can run Python code.
        drop(earlier);
        Ok(())
    }

    /// Keep the running loop of this thread, if one runs.
    ///
    /// Errors: as [`Self::set`].
    pub fn capture_running(&self, py: Python<'_>) -> PyResult<()> {
        static RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        let running = RUNNING_LOOP
            .import(py, "asyncio", "_get_running_loop")?
            .call0()?;
        match running.is_none() {
            true => Ok(()),
            false => self.set(&running),
        }
    }

    /// `None` before the first loop.
    fn arrivals(&self) -> Option<LoopArrivals> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<LoopArrivals>> {
        self.arrivals.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Build `AppCodeParts` from Python's `code` dict plus shared `EventLoopSlot`.
pub fn parse_app_code(
    py: Python<'_>,
    code: &Bound<'_, PyDict>,
    loop_slot: &EventLoopSlot,
) -> PyResult<AppCodeParts> {
    let tasks = parse_task_bodies(&req_dict(code, "tasks")?, loop_slot)?;
    let database_steps = parse_db_step_bodies(&req_dict(code, "database_steps")?, loop_slot)?;
    let workflows = parse_workflow_code(&req_dict(code, "workflows")?, loop_slot)?;
    let value_types = parse_value_types(&req_list(code, "value_types")?)?;
    let child_start = parse_child_start_hooks(&req_list(code, "child_start")?, loop_slot)?;
    let codec = match code.get_item(pyo3::intern!(py, "value_codec"))? {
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
/// A version whose key (`workflow_code_key`) the registry cannot hold is not
/// registered: the check refuses its declaration (`NAME_INVALID`,
/// `VALUE_OUT_OF_BOUND`), so no engine runs it.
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
        let Some(key) = workflow_code_key(d)? else {
            continue;
        };
        let is_blocking = req_bool(d, "is_blocking")?;
        let callable = req_item(d, "body")?.unbind();
        let body: Arc<dyn DurableBody> = Arc::new(PyDurableBody {
            callable: Arc::new(callable),
            is_blocking,
            loop_slot: loop_slot.clone(),
        });
        wf_code
            .register_durable(key, body)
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
            callable: Arc::new(callable),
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
        let outcome = attach(|py| -> Result<(), String> {
            (json_text,)
                .into_pyobject(py)
                .and_then(|arguments| call_app_code(handler.bind(py), arguments))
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
    let callable = Arc::new(callable);
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let callable = Arc::clone(&callable);
        let loop_slot = loop_slot.clone();
        Box::pin(async move {
            let input = view.input.clone();
            let attempt = CoreAttempt::from_view(handle, &view);
            run_py_coro_on_loop(
                &loop_slot,
                move |py| {
                    let py_attempt = Py::new(py, attempt)?;
                    let py_input = PyBytes::new(py, &input);
                    callable.bind(py).call1((py_attempt, py_input))
                },
                decode_stand_in_result,
            )
            .await
            .unwrap_or_else(|failure| stand_in_end_of_coro_failure(&failure))
        })
    })
}

/// Build a `BlockingStandIn` for `TestRuntime.with_blocking_body`.
pub fn make_blocking_stand_in(callable: Py<PyAny>) -> BlockingStandIn {
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let input = view.input.clone();
        let attempt = CoreAttempt::from_view(handle, &view);
        attach(|py| {
            let Ok(py_attempt) = Py::new(py, attempt) else {
                return stand_in_client_end(
                    ClientEnd::BeforeBodyStart,
                    "failed to allocate CoreAttempt",
                );
            };
            let py_input = PyBytes::new(py, &input);
            let returned = (py_attempt, py_input)
                .into_pyobject(py)
                .and_then(|arguments| call_app_code(callable.bind(py), arguments));
            match returned {
                Ok(result_obj) => decode_stand_in_result(py, &result_obj.unbind()),
                Err(err) => stand_in_unhandled(&format_py_err(py, &err)),
            }
        })
        .unwrap_or_else(|| {
            stand_in_client_end(
                ClientEnd::BeforeBodyStart,
                "Python interpreter shutting down",
            )
        })
    })
}

/// Build a `DatabaseStepStandIn` for `TestRuntime.with_database_step_body`.
pub fn make_db_step_stand_in(
    callable: Py<PyAny>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
) -> DatabaseStepStandIn {
    Arc::new(PyDatabaseStepBody {
        callable: Arc::new(callable),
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
                    callable: Arc::new(body),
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
                TaskRegistrationRefused::NameEmpty | TaskRegistrationRefused::NameRegistered { .. },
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
            // The check reports the name (`NAME_INVALID`,
            // `NAME_TEXT_INVALID`); the body is not registered.
            Err(
                RegisteredNameRefused::Empty
                | RegisteredNameRefused::AboveMaximum { .. }
                | RegisteredNameRefused::HasNul(_),
            ) => continue,
        };
        let body: Arc<dyn DatabaseStepBody> = Arc::new(PyDatabaseStepBody {
            callable: Arc::new(callable),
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
        "DURABLE_STEP_OUTCOME" => name
            .zip(registrable_version(&req_number(d, "version")?))
            .zip(RegisteredName::new(req_str(d, "step")?).ok())
            .map(
                |((function, version), step)| StoredValueOwner::DurableStepOutcome {
                    function,
                    version,
                    step,
                },
            ),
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
                attach(|py| {
                    (kind_str,)
                        .into_pyobject(py)
                        .and_then(|arguments| call_app_code(callable.bind(py), arguments))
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
        run_py_coro_on_loop(
            &loop_slot,
            move |py| callable.bind(py).call1((kind_str,)),
            |_py, _returned| (),
        )
        .await
        .map_err(|failure| ChildHookFailure {
            cause: failure.to_string(),
        })
    })
}

struct PyAsyncTask {
    task_name: String,
    callable: Arc<Py<PyAny>>,
    loop_slot: EventLoopSlot,
}

impl PyAsyncTask {
    /// Whose code the body of `attempt` is on the loop: the run of the task,
    /// or, for an inline step, the wake-up that runs it. `None` for a body
    /// outside a run.
    fn occupant(
        &self,
        attempt: &AttemptHandle,
        task_run_id: Option<Uuid>,
        run_tasks: Option<&Arc<RunTasks>>,
    ) -> Option<LoopOccupant> {
        let holder = match attempt.fence() {
            HeldFence::Here(CallOrigin::InlineStep(step)) => {
                LoopHolder::WakeUp(step.workflow_run.uuid())
            }
            HeldFence::Here(CallOrigin::Attempt(_) | CallOrigin::App)
            | HeldFence::InWorkerParent => LoopHolder::Run(task_run_id?),
        };
        Some(LoopOccupant::new(holder, self.loop_slot.watch(), run_tasks))
    }
}

impl AsyncTaskFn for PyAsyncTask {
    /// The start of the body waits in the queue of the `asyncio` loop, and the
    /// loop begins it ([`crate::loop_occupant`] notes it at its first step).
    fn body_start(&self) -> AsyncBodyStart {
        AsyncBodyStart::OnTheHostLoop
    }

    fn execute(&self, args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            // Before the first use of the interpreter: another body can hold it for
            // seconds, and this one has not begun.
            let host_wait = wait_of_the_run();
            let attempt_handle = match current_attempt() {
                Ok(handle) => handle,
                Err(err) => panic!("client defect: no AttemptHandle in task scope: {err}"),
            };
            let scope = run_task_attempt().ok();
            let run_tasks = RunTasks::of_current_run();
            let occupant = self.occupant(
                &attempt_handle,
                scope.as_ref().map(|attempt| attempt.task_id()),
                run_tasks.as_ref(),
            );
            let attempt = CoreAttempt::from_scope(
                attempt_handle,
                self.task_name.clone(),
                scope,
                run_cancel_signal().ok(),
                run_tasks.clone(),
            );
            let callable = Arc::clone(&self.callable);
            run_body_on_loop(
                &self.loop_slot,
                move |py| {
                    let py_attempt = Py::new(py, attempt)?;
                    let py_input = PyBytes::new(py, &args);
                    callable.bind(py).call1((py_attempt, py_input))
                },
                decode_raw_task_result,
                occupant,
                run_tasks,
                &self.task_name,
                CoroBegin::InATurn(host_wait),
            )
            .await
            .unwrap_or_else(|failure| task_end_of_coro_failure(&failure))
        })
    }
}

struct PyBlockingTask {
    task_name: String,
    callable: Py<PyAny>,
}

impl BlockingTaskFn for PyBlockingTask {
    fn execute(&self, args: Vec<u8>) -> RawTaskResult {
        let attempt_handle = match current_attempt() {
            Ok(handle) => handle,
            Err(err) => panic!("client defect: no AttemptHandle in blocking task scope: {err}"),
        };
        let attempt = CoreAttempt::from_scope(
            attempt_handle,
            self.task_name.clone(),
            run_task_attempt().ok(),
            run_cancel_signal().ok(),
            None,
        );
        attach(|py| {
            let Ok(py_attempt) = Py::new(py, attempt) else {
                return task_client_end(
                    ClientEnd::BeforeBodyStart,
                    "failed to allocate CoreAttempt",
                );
            };
            let py_input = PyBytes::new(py, &args);
            let returned = (py_attempt, py_input)
                .into_pyobject(py)
                .and_then(|arguments| call_app_code(self.callable.bind(py), arguments));
            match returned {
                Ok(obj) => decode_raw_task_result(py, &obj.unbind()),
                Err(err) => task_unhandled(&format_py_err(py, &err)),
            }
        })
        .unwrap_or_else(|| {
            task_client_end(
                ClientEnd::BeforeBodyStart,
                "Python interpreter shutting down",
            )
        })
    }
}

struct PyDatabaseStepBody {
    callable: Arc<Py<PyAny>>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
}

impl DatabaseStepBody for PyDatabaseStepBody {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        // Before the first use of the interpreter: another body can hold it for seconds.
        let host_wait = tx.waits_for_its_host();
        let callable = Arc::clone(&self.callable);
        let is_blocking = self.is_blocking;
        let loop_slot = self.loop_slot.clone();
        let workflow_run_id = tx.workflow_run_id();
        Box::pin(async move {
            let (step_tx, mut stmt_rx) = CoreStepTx::pair();
            let host_fut: Pin<Box<dyn Future<Output = CoroAnswer<StepEnd>> + Send>> = if is_blocking
            {
                Box::pin(blocking_step_answer(
                    callable,
                    step_tx,
                    plain_input,
                    host_wait,
                ))
            } else {
                Box::pin(run_wake_up_code_on_loop(
                    &loop_slot,
                    workflow_run_id,
                    DATABASE_STEP_BODY,
                    CoroBegin::AtOnce(Some(host_wait)),
                    move |py| {
                        let arguments = step_arguments(py, step_tx, &plain_input)?;
                        callable.bind(py).call1(arguments)
                    },
                    decode_db_step_result,
                ))
            };
            let mut host_fut = host_fut;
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
                                tx.run_caller_wire(call, ClientFamily::Python).await;
                            let _ignored = reply.send(wire_reply);
                        }
                        None => break host_fut.await,
                    }
                }
            };
            raw_outcome.unwrap_or_else(|failure| Err(step_end_of_coro_failure(&failure)))
        })
    }
}

/// The end of a database step: its stored result, or why it has none.
type StepEnd = Result<Vec<u8>, DatabaseStepBodyError>;

/// Runs the blocking body `callable` of a database step on a thread of the
/// runtime, with its transaction `step_tx` and its stored input, and gives the
/// end that it returned or why it gave none. `host_wait` ends when the body has
/// its thread and the interpreter.
async fn blocking_step_answer(
    callable: Arc<Py<PyAny>>,
    step_tx: CoreStepTx,
    plain_input: Vec<u8>,
    host_wait: HostWait,
) -> CoroAnswer<StepEnd> {
    // The thread is work of the wake-up until the body returned, as the thread of a
    // blocking durable body is.
    let held = hold_blocking_code(DATABASE_STEP_BODY).map_err(|refused| {
        CoroFailure::NotBegun(format!(
            "the body of the database step did not start: {refused}"
        ))
    })?;
    let joined = tokio::task::spawn_blocking(move || {
        // Ends with the body, also when its call panics.
        let _held = held;
        attach(|py| {
            // The body has its thread and the interpreter: it begins.
            drop(host_wait);
            step_arguments(py, step_tx, &plain_input)
                .and_then(|arguments| call_app_code(callable.bind(py), arguments))
                .map(|returned| decode_db_step_result(py, &returned.unbind()))
                .map_err(|e| CoroFailure::Raised(format_py_err(py, &e)))
        })
        .unwrap_or_else(|| {
            Err(CoroFailure::NotBegun(
                "Python interpreter shutting down".to_owned(),
            ))
        })
    })
    .await;
    // A blocking task is never cancelled once it runs: a cancel is a runtime that
    // ended before the body began, and a panic is a defect of the call.
    match joined {
        Ok(res) => res,
        Err(e) if e.is_panic() => Err(CoroFailure::Defect(e.to_string())),
        Err(e) => Err(CoroFailure::NotBegun(e.to_string())),
    }
}

/// What the body of a database step gets: its transaction and its stored input.
fn step_arguments<'py>(
    py: Python<'py>,
    step_tx: CoreStepTx,
    plain_input: &[u8],
) -> PyResult<Bound<'py, PyTuple>> {
    (Py::new(py, step_tx)?, PyBytes::new(py, plain_input)).into_pyobject(py)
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

/// The client end of a coroutine that gave no value for `failure`, or `None`
/// for a raise or a cancel, which the body caused: a body ends unhandled then.
/// Pure.
fn client_end_of(failure: &CoroFailure) -> Option<ClientEnd> {
    match failure {
        CoroFailure::Raised(_) | CoroFailure::Cancelled => None,
        CoroFailure::NotBegun(_) => Some(ClientEnd::BeforeBodyStart),
        CoroFailure::AnswerLost => Some(ClientEnd::ChildProcessEnded),
        CoroFailure::Defect(_) => Some(ClientEnd::ClientDefect),
    }
}

/// The end of a task attempt whose coroutine gave no value for `failure`. Pure.
fn task_end_of_coro_failure(failure: &CoroFailure) -> RawTaskResult {
    let text = failure.to_string();
    match client_end_of(failure) {
        Some(end) => task_client_end(end, &text),
        None => task_unhandled(&text),
    }
}

/// The end of a database step whose coroutine gave no value for `failure`.
/// Pure.
fn step_end_of_coro_failure(failure: &CoroFailure) -> DatabaseStepBodyError {
    let text = failure.to_string();
    match client_end_of(failure) {
        Some(end) => step_client_end(end, &text),
        None => DatabaseStepBodyError::Unhandled(text),
    }
}

struct PyDurableBody {
    callable: Arc<Py<PyAny>>,
    is_blocking: bool,
    loop_slot: EventLoopSlot,
}

impl DurableBody for PyDurableBody {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let callable = Arc::clone(&self.callable);
        let is_blocking = self.is_blocking;
        let loop_slot = self.loop_slot.clone();
        Box::pin(async move {
            let py_ctx = CoreDurableContext::new(context.clone());
            let end = match is_blocking {
                true => end_of_blocking_durable_body(callable, py_ctx).await,
                false => {
                    let workflow_run_id = context.workflow_run_id();
                    end_of_async_durable_body(callable, py_ctx, &loop_slot, workflow_run_id).await
                }
            };
            context.settle_body_end(end).await
        })
    }
}

/// The name of a durable body in the reports of the work of its wake-up.
const DURABLE_BODY: &str = "durable body";
/// The name of the body of a database step in the same reports.
const DATABASE_STEP_BODY: &str = "database step body";

/// Runs the blocking durable body `callable` on a thread of the runtime, and
/// gives its end. The thread is work of the wake-up until the body returned:
/// nothing can stop it, and a drop of this future leaves it running.
async fn end_of_blocking_durable_body(
    callable: Arc<Py<PyAny>>,
    py_ctx: CoreDurableContext,
) -> HostBodyEnd {
    let held = match hold_blocking_code(DURABLE_BODY) {
        Ok(held) => held,
        Err(refused) => {
            return durable_body_not_run(
                "RuntimeError",
                &format!("the durable body did not start: {refused}"),
            )
        }
    };
    let joined = tokio::task::spawn_blocking(move || {
        // Ends with the body, also when its call panics.
        let _held = held;
        attach(|py| {
            let Ok(ctx_obj) = Py::new(py, py_ctx) else {
                return durable_body_not_run(
                    "RuntimeError",
                    "failed to allocate CoreDurableContext",
                );
            };
            let returned = (ctx_obj,)
                .into_pyobject(py)
                .and_then(|arguments| call_app_code(callable.bind(py), arguments));
            match returned {
                Ok(obj) => decode_durable_body_end(py, &obj.unbind()),
                Err(err) => classify_durable_py_err(py, &err),
            }
        })
        .unwrap_or_else(|| durable_body_not_run("RuntimeError", "Python interpreter shutting down"))
    })
    .await;
    joined.unwrap_or_else(|failed| durable_body_not_run("RuntimeError", &failed.to_string()))
}

/// Runs the async durable body `callable` on the event loop of the child, in
/// the wake-up of the workflow run `workflow_run_id`, and gives its end.
async fn end_of_async_durable_body(
    callable: Arc<Py<PyAny>>,
    py_ctx: CoreDurableContext,
    loop_slot: &EventLoopSlot,
    workflow_run_id: Uuid,
) -> HostBodyEnd {
    run_wake_up_code_on_loop(
        loop_slot,
        workflow_run_id,
        DURABLE_BODY,
        CoroBegin::InATurn(wait_of_the_run()),
        move |py| {
            let ctx_obj = Py::new(py, py_ctx)?;
            callable.bind(py).call1((ctx_obj,))
        },
        decode_durable_body_end,
    )
    .await
    .unwrap_or_else(|failure| durable_body_not_run("Exception", &failure.to_string()))
}

/// The end of a durable body that gave none: its call failed with the error
/// `error_type` and the text `message`. Pure.
fn durable_body_not_run(error_type: &str, message: &str) -> HostBodyEnd {
    HostBodyEnd::Raised {
        error_type: BoundedText::new(error_type),
        message: BoundedText::new(message),
    }
}

/// Enters blocking code that starts now into the work of the scope around it,
/// named `name` in the reports: the scope is over only when the returned piece
/// is dropped. `None` outside a scope of the core (a test runtime).
///
/// Errors: the refusal of the core; nothing is entered, and the code must not
/// start.
fn hold_blocking_code(name: &str) -> Result<Option<HostWork>, HostWorkRefused> {
    match current_run() {
        Ok(scope) => scope.register_host_work(name).map(Some),
        Err(RunHandleRefused::NotInAnAsyncRun) => Ok(None),
    }
}

struct PyGraphTextBuilder {
    callable: Arc<Py<PyAny>>,
    loop_slot: EventLoopSlot,
}

impl GraphTextBuilder for PyGraphTextBuilder {
    fn build_text<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
        let plain_input = ctx.plain_input.clone();
        let workflow_name = ctx.workflow_name.clone();
        let version = ctx.version;
        let origin = ctx.origin.clone();
        let root_origin = ctx.root_origin.clone();
        let callable = Arc::clone(&self.callable);
        let loop_slot = self.loop_slot.clone();
        Box::pin(async move {
            let Some(plain_bytes) = plain_input else {
                return Err(GraphBuildUserError::new(
                    "graph build has no plain input: the stored input is opaque",
                )
                .into());
            };
            let joined = tokio::task::spawn_blocking(move || {
                attach(|py| {
                    let py_input = PyBytes::new(py, &plain_bytes);
                    let raised = |e: PyErr| GraphBuildUserError::new(format_py_err(py, &e));
                    let origin_to_py = crate::durable_context::workflow_origin_to_py;
                    let py_origin = origin_to_py(py, &origin).map_err(raised)?;
                    let py_root_origin = origin_to_py(py, &root_origin).map_err(raised)?;
                    let answer = (workflow_name, version, py_input, py_origin, py_root_origin)
                        .into_pyobject(py)
                        .and_then(|arguments| call_app_code(callable.bind(py), arguments))
                        .map_err(raised)?;
                    decode_graph_answer(&answer)
                })
                .unwrap_or_else(|| {
                    Err(GraphBuildUserError::new("Python interpreter shutting down").into())
                })
            })
            .await;
            let _ = loop_slot;
            match joined {
                Ok(answer) => answer,
                Err(e) => Err(GraphBuildUserError::new(e.to_string()).into()),
            }
        })
    }
}

/// The answer of the Python graph builder runner: the blueprint text of a
/// kind `BLUEPRINT`, or an unreadable input of a kind `INPUT_UNREADABLE`. An
/// answer of another shape is a failed build that names the shape.
fn decode_graph_answer(answer: &Bound<'_, PyAny>) -> Result<String, GraphTextFailure> {
    let Ok(d) = answer.cast::<PyDict>() else {
        return Err(GraphBuildUserError::new("graph builder runner must return dict").into());
    };
    let kind = required_text(d, "kind", "graph builder result");
    match kind.as_str() {
        "BLUEPRINT" => blueprint_text(d),
        "INPUT_UNREADABLE" => {
            const SUBJECT: &str = "graph builder result INPUT_UNREADABLE";
            Err(GraphTextFailure::InputUnreadable(GraphInputUnreadable {
                declared_type: required_text(d, "declared_type", SUBJECT),
                cause: required_text(d, "cause", SUBJECT),
            }))
        }
        other => Err(GraphBuildUserError::new(format!(
            "graph builder result of unknown kind {other:?}"
        ))
        .into()),
    }
}

/// The blueprint text of an answer of the kind `BLUEPRINT`. It takes no escape
/// for a code point that UTF-8 cannot encode ([`wire_text`] writes one): in a
/// JSON text the escape is another text.
///
/// Errors: a failed build with the error of Python for such a code point. The
/// code of the builder gave it, for example in the id of a node.
fn blueprint_text(answer: &Bound<'_, PyDict>) -> Result<String, GraphTextFailure> {
    const SUBJECT: &str = "graph builder result BLUEPRINT";
    let text = match answer.get_item(pyo3::intern!(answer.py(), "text")) {
        Ok(Some(value)) => value,
        Ok(None) => panic!("client defect: {SUBJECT} names no text"),
        Err(err) => panic!("client defect: cannot read {SUBJECT}.text: {err}"),
    };
    let Ok(text) = text.cast::<PyString>() else {
        panic!("client defect: {SUBJECT}.text is not text");
    };
    match text.to_str() {
        Ok(text) => Ok(text.to_owned()),
        Err(refused) => Err(GraphBuildUserError::new(format_py_err(answer.py(), &refused)).into()),
    }
}

struct PyStoredValueTypeCheck {
    checker: Py<PyAny>,
}

impl StoredValueTypeCheck for PyStoredValueTypeCheck {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        with_host_callback_mark(|| {
            let outcome = attach(|py| -> Result<(), String> {
                let res = (PyBytes::new(py, stored),)
                    .into_pyobject(py)
                    .and_then(|arguments| call_app_code(self.checker.bind(py), arguments))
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

/// What a coroutine gave: what the core read from its value, or why it gave none.
type CoroAnswer<T> = Result<T, CoroFailure>;

/// Reads the value that a coroutine returned, on the thread of the loop.
type ReadReturned<T> = fn(Python<'_>, &Py<PyAny>) -> T;

/// Why a coroutine of a host call gave no value.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CoroFailure {
    /// The coroutine raised, or its asyncio task ended with an exception: the
    /// text of the exception. The wrapper of a body catches the exceptions of
    /// the body, so a raise here passed the wrapper.
    Raised(String),
    /// The asyncio task of the coroutine was cancelled.
    Cancelled,
    /// The coroutine never began: its run ended first, the loop did not take
    /// it, or the interpreter is ending. The text names which.
    NotBegun(String),
    /// The coroutine began, and its answer never came: the loop ended with it.
    AnswerLost,
    /// A defect of the bridge: the coroutine could not be made or watched, or
    /// its factory panicked. The text names the defect.
    Defect(String),
}

impl std::fmt::Display for CoroFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Raised(text) | Self::NotBegun(text) | Self::Defect(text) => f.write_str(text),
            Self::Cancelled => f.write_str("CancelledError: task cancelled"),
            Self::AnswerLost => f.write_str("asyncio task channel dropped without result"),
        }
    }
}

/// Where the one answer of a coroutine goes. A later answer changes nothing.
trait CoroReply: Send + Sync {
    /// Reads `returned`, the value of the coroutine, and sends what it read.
    fn returned(&self, py: Python<'_>, returned: Bound<'_, PyAny>);

    fn failed(&self, failure: CoroFailure);
}

/// The reply to a Rust future that waits for a `T`.
struct ReadReply<T> {
    read: ReadReturned<T>,
    answer: Mutex<Option<oneshot::Sender<CoroAnswer<T>>>>,
}

impl<T> ReadReply<T> {
    fn take(&self) -> Option<oneshot::Sender<CoroAnswer<T>>> {
        self.answer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

impl<T: Send> CoroReply for ReadReply<T> {
    /// A panic of the read is a defect of the bridge, and the answer names it: it
    /// never unwinds into the loop, where the future would wait forever.
    fn returned(&self, py: Python<'_>, returned: Bound<'_, PyAny>) {
        let Some(answer) = self.take() else {
            return;
        };
        let returned = returned.unbind();
        let read = std::panic::AssertUnwindSafe(|| (self.read)(py, &returned));
        let _waiter_gone = answer.send(std::panic::catch_unwind(read).map_err(defect_of_panic));
    }

    fn failed(&self, failure: CoroFailure) {
        if let Some(answer) = self.take() {
            let _waiter_gone = answer.send(Err(failure));
        }
    }
}

/// The failure of a host call that panicked with `payload`: its subject and cause.
fn defect_of_panic(payload: Box<dyn std::any::Any + Send>) -> CoroFailure {
    let host_callback = perennial_core::refusal::CoreComponent::HostCallback;
    let defect = crate::defect::panic_to_defect(payload, host_callback);
    CoroFailure::Defect(format!(
        "PerennialDefect: {}: {}",
        defect.subject.text(),
        defect.cause.text()
    ))
}

type CoroFactory = Box<dyn for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send>;

/// Where the coroutine of one host call is on the loop.
enum CoroPlace {
    /// The loop has not started it.
    NotStarted,
    /// Its asyncio task, and the loop that runs it.
    Started {
        task: Py<PyAny>,
        event_loop: Py<PyAny>,
    },
    /// The Rust future that waited for it is gone: the loop starts nothing.
    Abandoned,
}

/// The place of a coroutine, shared by its starter on the loop and the Rust
/// future that waits for it.
type SharedPlace = Arc<Mutex<CoroPlace>>;

fn lock_place(place: &SharedPlace) -> std::sync::MutexGuard<'_, CoroPlace> {
    // A poisoned lock means a panic while it was held; the place is a valid value.
    place.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The left work of the run whose body a coroutine is, and the piece of the
/// body itself, which the Rust future or its watcher holds.
#[derive(Clone)]
struct BodyRun {
    tasks: Arc<RunTasks>,
    piece: Weak<HostWork>,
}

/// Bridge task completion callback for Python coroutines scheduled onto the host loop.
#[pyclass(module = "perennial._core", name = "_PyCoroDone", frozen)]
struct PyCoroDone {
    reply: Arc<dyn CoroReply>,
    /// The run whose body the coroutine is: the tasks that the body left are
    /// registered with the core before the answer is sent.
    body_run: Option<BodyRun>,
}

#[pymethods]
impl PyCoroDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) -> PyResult<()> {
        if let Some(BodyRun { tasks, piece }) = &self.body_run {
            if let Err(error) = task
                .call_method0(pyo3::intern!(py, "get_loop"))
                .and_then(|event_loop| tasks.adopt_alive(py, &event_loop, piece))
            {
                error.write_unraisable(py, Some(task));
            }
        }
        match value_of(task) {
            Ok(returned) => self.reply.returned(py, returned),
            Err(failure) => self.reply.failed(failure),
        }
        Ok(())
    }
}

/// The value of `task`, the ended asyncio task of a coroutine, or why it has none.
fn value_of<'py>(task: &Bound<'py, PyAny>) -> Result<Bound<'py, PyAny>, CoroFailure> {
    let py = task.py();
    let defect = |error: PyErr| CoroFailure::Defect(format_py_err(py, &error));
    let was_cancelled = task
        .call_method0(pyo3::intern!(py, "cancelled"))
        .and_then(|cancelled| cancelled.is_truthy());
    if was_cancelled.unwrap_or(false) {
        return Err(CoroFailure::Cancelled);
    }
    let exception = task
        .call_method0(pyo3::intern!(py, "exception"))
        .map_err(defect)?;
    if !exception.is_none() {
        return Err(CoroFailure::Raised(format_py_exception(&exception)));
    }
    task.call_method0(pyo3::intern!(py, "result"))
        .map_err(|error| CoroFailure::Raised(format_py_err(py, &error)))
}

/// When the loop begins a coroutine that the core starts.
/// The value is the wait of the run for its host, which ends when the body begins.
#[derive(Debug)]
enum CoroBegin {
    /// In a turn in which no other body is set going.
    InATurn(Option<HostWait>),
    /// When the loop finds it: the body of a database step, whose transaction is
    /// open. It holds a connection of the pool of the steps, which bounds how many
    /// begin together.
    AtOnce(Option<HostWait>),
}

/// Where the arrival of a start on the loop puts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrivalPlace {
    InATurn,
    AtOnce,
}

/// Why a coroutine did not begin: its loop closed first.
const LOOP_IS_CLOSED: &str = "the event loop of the host is closed";

/// The start of one coroutine on its way to the thread of the loop.
struct CoroArrival {
    arrives: ArrivalPlace,
    make_coro: CoroFactory,
    host_wait: Option<HostWait>,
    occupant: Option<LoopOccupant>,
    place: SharedPlace,
    reply: Arc<dyn CoroReply>,
    body_run: Option<BodyRun>,
}

impl LoopArrival for CoroArrival {
    /// Runs the start now, or gives it a later turn. A start that gets no turn is
    /// answered as a defect: its body did not begin.
    ///
    /// Errors: as [`crate::loop_turns::LoopTurns::add`].
    fn arrive(self: Box<Self>, event_loop: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = event_loop.py();
        let occupant = self.occupant.map(|occupant| Py::new(py, occupant));
        let occupant = match occupant.transpose() {
            Ok(occupant) => occupant,
            Err(error) => {
                let failure = CoroFailure::Defect(format_py_err(py, &error));
                self.reply.failed(failure);
                return Ok(());
            }
        };
        let start = PyCoroStart {
            event_loop: event_loop.clone().unbind(),
            make_coro: Mutex::new(Some(self.make_coro)),
            host_wait: Mutex::new(self.host_wait),
            occupant,
            place: self.place,
            reply: self.reply,
            body_run: self.body_run,
        };
        match self.arrives {
            ArrivalPlace::InATurn => match turns_of(event_loop) {
                Ok(turns) => turns.add(event_loop, Box::new(start)),
                Err(error) => {
                    let failure = CoroFailure::Defect(format_py_err(py, &error));
                    start.reply.failed(failure);
                    Ok(())
                }
            },
            ArrivalPlace::AtOnce => {
                let _used = start.run(py);
                Ok(())
            }
        }
    }

    fn refused(self: Box<Self>) {
        let why = LOOP_IS_CLOSED.to_owned();
        self.reply.failed(CoroFailure::NotBegun(why));
    }
}

/// The start of a coroutine inside a new `contextvars.Context` on the
/// host asyncio event loop.
struct PyCoroStart {
    event_loop: Py<PyAny>,
    make_coro: Mutex<Option<CoroFactory>>,
    /// The wait of the run for its host: from the call of the core until the body
    /// begins, or until the start is dropped.
    host_wait: Mutex<Option<HostWait>>,
    /// Whose code the coroutine is, when the core can name it.
    occupant: Option<Py<LoopOccupant>>,
    place: SharedPlace,
    reply: Arc<dyn CoroReply>,
    body_run: Option<BodyRun>,
}

impl LoopStep for PyCoroStart {
    /// Start the coroutine. A panic of the start (a defect of the factory
    /// that builds the coroutine) is caught and answered on the reply slot
    /// as the defect, with its subject and cause: it never unwinds into the
    /// loop, where the awaiting core call would wait forever.
    fn run(&self, py: Python<'_>) -> TurnUse {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.start_task(py))) {
            Ok(end) => end,
            Err(payload) => {
                self.reply.failed(defect_of_panic(payload));
                TurnUse::NotTaken
            }
        }
    }
}

impl PyCoroStart {
    /// The body of [`LoopStep::run`]: every failure is answered on
    /// the reply slot. A coroutine whose waiter is gone does not start: the
    /// loop was busy, and the core has ended the call since.
    fn start_task(&self, py: Python<'_>) -> TurnUse {
        if matches!(*lock_place(&self.place), CoroPlace::Abandoned) {
            return TurnUse::NotTaken;
        }
        let task = match self.create_task(py) {
            Ok(Some(task)) => task,
            Ok(None) => return TurnUse::NotTaken,
            Err(err) => {
                self.reply
                    .failed(CoroFailure::Defect(format_py_err(py, &err)));
                return TurnUse::NotTaken;
            }
        };
        let done = PyCoroDone {
            reply: Arc::clone(&self.reply),
            body_run: self.body_run.clone(),
        };
        if let Err(err) = task.call_method1(pyo3::intern!(py, "add_done_callback"), (done,)) {
            self.reply
                .failed(CoroFailure::Defect(format_py_err(py, &err)));
        }
        if self.is_abandoned_with(&task) {
            // The waiter left while the task was made: the task ends before
            // its first step. A failed cancel leaves it as the loop has it.
            if let Err(err) = task.call_method0(pyo3::intern!(py, "cancel")) {
                err.write_unraisable(py, Some(&task));
            }
            return TurnUse::Taken;
        }
        // A body whose coroutine no held step begins (no occupant) begins with
        // its task; the wait of a held body went to its coroutine.
        let holds_the_wait = self
            .host_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some();
        if holds_the_wait {
            note_a_body_began();
        }
        TurnUse::Taken
    }

    /// The asyncio task of the coroutine, in a new context that carries the
    /// mark of its occupant; `None` when the coroutine was started before.
    fn create_task<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(make) = self
            .make_coro
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return Ok(None);
        };
        let coro = make(py)?;
        // No copy of the current context: the callback that gives this turn can have
        // the context of the body that asked for it.
        let fresh_ctx = new_context(py)?;
        let coro = match &self.occupant {
            Some(occupant) => {
                let occupant = occupant.bind(py);
                mark_context(&fresh_ctx, occupant)?;
                let host_wait = self
                    .host_wait
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                occupant.get().steps_of_body(coro, host_wait)?
            }
            None => coro,
        };
        let kwargs = PyDict::new(py);
        kwargs.set_item(pyo3::intern!(py, "context"), fresh_ctx)?;
        let task = self.event_loop.bind(py).call_method(
            pyo3::intern!(py, "create_task"),
            (coro,),
            Some(&kwargs),
        )?;
        Ok(Some(task))
    }

    /// Give `task` to the waiter of the coroutine; `true` when the waiter is
    /// gone, so nobody else cancels the task.
    fn is_abandoned_with(&self, task: &Bound<'_, PyAny>) -> bool {
        let mut place = lock_place(&self.place);
        match *place {
            CoroPlace::Abandoned => true,
            CoroPlace::NotStarted | CoroPlace::Started { .. } => {
                *place = CoroPlace::Started {
                    task: task.clone().unbind(),
                    event_loop: self.event_loop.clone_ref(task.py()),
                };
                false
            }
        }
    }
}

/// The wait of a Rust future for a coroutine on the host loop.
///
/// A drop before the answer (the core dropped the call) abandons the
/// coroutine: one that the loop has not started never starts, and one that
/// runs is cancelled at its current `await`. The coroutine of a run's body
/// stays work of its run until it ended ([`RunTasks::stop_body`]).
struct CoroWait<T: Send + 'static> {
    open: Option<OpenWait<T>>,
}

struct OpenWait<T> {
    place: SharedPlace,
    answer: oneshot::Receiver<CoroAnswer<T>>,
    /// The run and the piece of the body, when the coroutine is a body.
    body: Option<(Arc<RunTasks>, Piece)>,
}

impl<T: Send + 'static> CoroWait<T> {
    /// The answer of the coroutine. The piece of a body ends before the
    /// answer goes on, so the run sees no work of a body that returned.
    async fn answered(mut self) -> CoroAnswer<T> {
        let Some(open) = self.open.as_mut() else {
            unreachable!("a wait is open until it is answered or dropped")
        };
        let answer = (&mut open.answer).await;
        let answer = answer.unwrap_or_else(|_loop_dropped_it| Err(open.end_without_an_answer()));
        self.open = None;
        answer
    }
}

impl<T> OpenWait<T> {
    /// Why no answer comes any more: the loop closed, and dropped the start of the
    /// coroutine or the callback of its task.
    fn end_without_an_answer(&self) -> CoroFailure {
        match *lock_place(&self.place) {
            CoroPlace::NotStarted => CoroFailure::NotBegun(LOOP_IS_CLOSED.to_owned()),
            CoroPlace::Started { .. } => CoroFailure::AnswerLost,
            CoroPlace::Abandoned => unreachable!("only the drop of an open wait abandons it"),
        }
    }
}

impl<T: Send + 'static> Drop for CoroWait<T> {
    fn drop(&mut self) {
        let Some(open) = self.open.take() else {
            return;
        };
        let OpenWait {
            place,
            answer,
            body,
        } = open;
        let before = std::mem::replace(&mut *lock_place(&place), CoroPlace::Abandoned);
        match (before, body) {
            (CoroPlace::Started { task, event_loop }, Some((tasks, piece))) => {
                tasks.stop_body(piece, task, event_loop, answer);
            }
            (CoroPlace::Started { task, event_loop }, None) => cancel_on_loop(&task, &event_loop),
            // The starter finds the place abandoned and starts nothing.
            (CoroPlace::NotStarted | CoroPlace::Abandoned, _) => {}
        }
    }
}

/// Schedule a coroutine factory onto `loop_slot`'s asyncio event loop inside a
/// new `contextvars.Context`, and await what `read` reads from its value.
async fn run_py_coro_on_loop<F, T>(
    loop_slot: &EventLoopSlot,
    make_coro: F,
    read: ReadReturned<T>,
) -> CoroAnswer<T>
where
    F: for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send + 'static,
    T: Send + 'static,
{
    run_on_loop(
        loop_slot,
        Box::new(make_coro),
        read,
        None,
        None,
        CoroBegin::InATurn(None),
    )
    .await
}

/// [`run_body_on_loop`] for code that runs inside the wake-up of the workflow
/// run `workflow_run_id`: its durable body, or the body of a database step. The
/// core names the wake-up when the code blocks the loop. The code is work of
/// the wake-up when the core polls this future in the scope of the wake-up.
async fn run_wake_up_code_on_loop<F, T>(
    loop_slot: &EventLoopSlot,
    workflow_run_id: Uuid,
    code_name: &str,
    begin: CoroBegin,
    make_coro: F,
    read: ReadReturned<T>,
) -> CoroAnswer<T>
where
    F: for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send + 'static,
    T: Send + 'static,
{
    let run_tasks = RunTasks::of_current_run();
    let occupant = LoopOccupant::new(
        LoopHolder::WakeUp(workflow_run_id),
        loop_slot.watch(),
        run_tasks.as_ref(),
    );
    run_body_on_loop(
        loop_slot,
        make_coro,
        read,
        Some(occupant),
        run_tasks,
        code_name,
        begin,
    )
    .await
}

/// [`run_py_coro_on_loop`] for the body of an async run, or of a wake-up, named
/// `body_name`, which is the code of `occupant`: with `run_tasks`, the coroutine
/// is work of its run from before its start to its end, and the asyncio tasks
/// that it leaves are registered with the core when it ends.
async fn run_body_on_loop<F, T>(
    loop_slot: &EventLoopSlot,
    make_coro: F,
    read: ReadReturned<T>,
    occupant: Option<LoopOccupant>,
    run_tasks: Option<Arc<RunTasks>>,
    body_name: &str,
    begin: CoroBegin,
) -> CoroAnswer<T>
where
    F: for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>> + Send + 'static,
    T: Send + 'static,
{
    let body = match run_tasks {
        None => None,
        Some(tasks) => match tasks.hold_body(body_name) {
            Ok(piece) => Some((tasks, piece)),
            // The run ended before its body started: the core drops this future.
            Err(refused) => {
                return Err(CoroFailure::NotBegun(format!(
                    "the body did not start: {refused}"
                )))
            }
        },
    };
    run_on_loop(loop_slot, Box::new(make_coro), read, occupant, body, begin).await
}

/// The wait of the current run for its host, from now on; `None` outside a run.
fn wait_of_the_run() -> Option<HostWait> {
    run_cancel_signal()
        .ok()
        .map(|signal| signal.waits_for_its_host())
}

async fn run_on_loop<T: Send + 'static>(
    loop_slot: &EventLoopSlot,
    make_coro: CoroFactory,
    read: ReadReturned<T>,
    occupant: Option<LoopOccupant>,
    body: Option<(Arc<RunTasks>, Piece)>,
    begin: CoroBegin,
) -> CoroAnswer<T> {
    let (arrives, host_wait) = match begin {
        CoroBegin::InATurn(wait) => (ArrivalPlace::InATurn, wait),
        CoroBegin::AtOnce(wait) => (ArrivalPlace::AtOnce, wait),
    };
    let (tx, rx) = oneshot::channel();
    let place: SharedPlace = Arc::new(Mutex::new(CoroPlace::NotStarted));
    let body_run = body.as_ref().map(|(tasks, piece)| BodyRun {
        tasks: Arc::clone(tasks),
        piece: Arc::downgrade(piece),
    });
    let Some(arrivals) = loop_slot.arrivals() else {
        return Err(CoroFailure::Defect(
            "no asyncio event loop registered for async host body".to_owned(),
        ));
    };
    // The start holds the only sender: when it, or the done callback, ends
    // without an answer, the sender is dropped and the wait ends.
    arrivals.bring(Box::new(CoroArrival {
        arrives,
        make_coro,
        host_wait,
        occupant,
        place: Arc::clone(&place),
        reply: Arc::new(ReadReply {
            read,
            answer: Mutex::new(Some(tx)),
        }),
        body_run,
    }));
    let wait = CoroWait {
        open: Some(OpenWait {
            place,
            answer: rx,
            body,
        }),
    };
    wait.answered().await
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
    fn code(&self) -> perennial_core::catalog::BuiltInCode {
        match self {
            Self::NeverLookedAt(_) => perennial_core::catalog::BuiltInCode::UnhandledFailedOutcome,
            Self::MaybeNeverLookedAt(_) => {
                perennial_core::catalog::BuiltInCode::UnhandledMaybeOutcome
            }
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

    fn error_data(&self) -> Option<&[u8]> {
        match self {
            Self::NeverLookedAt(_) | Self::MaybeNeverLookedAt(_) => None,
            Self::Returned(end) => end.error_data(),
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

/// A text member of a Python body answer as it crosses to Rust: a lone surrogate becomes a text escape
/// (`\ud800`), never a generic fallback text. Another Python error stays the error of the extraction.
fn wire_text(value: &Bound<'_, PyAny>) -> PyResult<String> {
    if !value.is_instance_of::<PyString>() {
        return value.extract::<String>();
    }
    match value.extract::<String>() {
        Ok(text) => Ok(text),
        Err(_) => {
            let encoded = value.call_method1(
                pyo3::intern!(value.py(), "encode"),
                ("utf-8", "backslashreplace"),
            )?;
            let decoded = encoded.call_method1(pyo3::intern!(value.py(), "decode"), ("utf-8",))?;
            decoded.extract::<String>()
        }
    }
}

/// A required text of a Python body answer, with bad code points escaped ([`wire_text`]). A missing member, a null or
/// a member that is no text is a client defect, not an empty text.
fn required_text(d: &Bound<'_, PyDict>, key: &str, subject: &str) -> String {
    match d.get_item(key) {
        Ok(Some(value)) if !value.is_none() => match wire_text(&value) {
            Ok(text) => text,
            Err(err) => panic!("client defect: {subject}.{key} is not text: {err}"),
        },
        Ok(Some(_)) => panic!("client defect: {subject}.{key} is null"),
        Ok(None) => panic!("client defect: {subject} names no {key}"),
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

/// Extract a Python `EncodedOutput` (zero-copy `ResultBlocks` move) or `PyBytes`.
fn extract_result_blocks(val: &Bound<'_, PyAny>) -> Option<ResultBlocks> {
    if let Ok(encoded) = val.cast::<crate::encode::EncodedOutput>() {
        return encoded.get().take_blocks();
    }
    val.cast::<PyBytes>()
        .ok()
        .map(|b| ResultBlocks::from_vec(b.as_bytes().to_vec()))
}

/// Extract a Python `EncodedOutput` (zero-copy `Vec<u8>` move for single block) or `PyBytes`.
fn extract_output_vec(val: &Bound<'_, PyAny>) -> Option<Vec<u8>> {
    if let Ok(encoded) = val.cast::<crate::encode::EncodedOutput>() {
        return encoded.get().take_vec();
    }
    val.cast::<PyBytes>().ok().map(|b| b.as_bytes().to_vec())
}

/// A required bytes member of a Python body answer. A missing member is a client defect, not empty bytes.
fn required_bytes(d: &Bound<'_, PyDict>, key: &str, subject: &str) -> Vec<u8> {
    match d.get_item(key) {
        Ok(Some(value)) if !value.is_none() => match extract_output_vec(&value) {
            Some(bytes) => bytes,
            None => panic!("client defect: {subject}.{key} is not bytes or EncodedOutput"),
        },
        Ok(_) => panic!("client defect: {subject} names no {key}"),
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

/// An optional bytes member of a Python body answer: absent or `None` is none; another type is a defect.
fn optional_bytes(d: &Bound<'_, PyDict>, key: &str, subject: &str) -> Option<Vec<u8>> {
    match d.get_item(key) {
        Ok(None) => None,
        Ok(Some(value)) if value.is_none() => None,
        Ok(Some(value)) => match extract_output_vec(&value) {
            Some(bytes) => Some(bytes),
            None => panic!("client defect: {subject}.{key} is not bytes or EncodedOutput"),
        },
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

/// An optional text member of a Python body answer, with bad code points escaped ([`wire_text`]): absent or `None` is
/// none; another type is a defect.
fn optional_text(d: &Bound<'_, PyDict>, key: &str, subject: &str) -> Option<String> {
    match d.get_item(key) {
        Ok(None) => None,
        Ok(Some(value)) if value.is_none() => None,
        Ok(Some(value)) => match wire_text(&value) {
            Ok(text) => Some(text),
            Err(err) => panic!("client defect: {subject}.{key} is not text: {err}"),
        },
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

/// An optional `i16` member of a Python body answer: absent or `None` is none; another type or a value outside
/// `i16` is a defect.
fn optional_i16(d: &Bound<'_, PyDict>, key: &str, subject: &str) -> Option<i16> {
    match d.get_item(key) {
        Ok(None) => None,
        Ok(Some(value)) if value.is_none() => None,
        Ok(Some(value)) => match value.extract::<i16>() {
            Ok(number) => Some(number),
            Err(err) => panic!("client defect: {subject}.{key} is not an i16: {err}"),
        },
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

/// The declared-error data of a task answer as strict JSON text. Malformed bytes or JSON are a client defect.
fn declared_error_data(d: &Bound<'_, PyDict>, subject: &str) -> Option<JsonText> {
    let bytes = optional_bytes(d, "error_data", subject)?;
    let text = match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(err) => panic!("client defect: the error_data of {subject} is not UTF-8: {err}"),
    };
    match JsonText::parse(&text) {
        Ok(parsed) => Some(parsed),
        Err(err) => panic!("client defect: the error_data of {subject} is not JSON: {err}"),
    }
}

/// Reads the dict of a body end of kind `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`,
/// `FAILED_OUTCOME_RETURNED` or `RETURNED_CAUSE_ABOVE_STORED_MAXIMUM` (the data of the returned outcome was not sent). A name that the core refuses (empty, over the bound) and any other
/// kind are an `Err` with the reason as text.
fn parse_body_outcome_end(kind: &str, d: &Bound<'_, PyDict>) -> Result<BodyOutcomeEnd, String> {
    let subject = format!("body outcome end {kind}");
    let call = required_text(d, "call", &subject);
    let outcome = required_text(d, "outcome", &subject);
    match kind {
        "UNHANDLED_FAILED_OUTCOME" => UnhandledFailedOutcome::new(&call, &outcome)
            .map(BodyOutcomeEnd::NeverLookedAt)
            .map_err(|refused| refused.to_string()),
        "UNHANDLED_MAYBE_OUTCOME" => UnhandledMaybeOutcome::new(&call, &outcome)
            .map(BodyOutcomeEnd::MaybeNeverLookedAt)
            .map_err(|refused| refused.to_string()),
        "FAILED_OUTCOME_RETURNED" => {
            let reason_code = required_text(d, "reason_code", &subject);
            let returned = ReturnedFailedOutcome::new(&call, &outcome, &reason_code)
                .map_err(|refused| refused.to_string())?;
            let returned = match optional_bytes(d, "error_data", &subject) {
                Some(data) => returned
                    .with_error_data(data)
                    .map_err(|refused| refused.to_string())?,
                None => returned,
            };
            Ok(BodyOutcomeEnd::Returned(returned))
        }
        "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM" => {
            let reason_code = required_text(d, "reason_code", &subject);
            ReturnedFailedOutcome::new(&call, &outcome, &reason_code)
                .map(|returned| {
                    BodyOutcomeEnd::Returned(returned.with_cause_above_stored_maximum())
                })
                .map_err(|refused| refused.to_string())
        }
        other => Err(format!("{other:?} is not the kind of a body outcome end")),
    }
}

/// The end of a task attempt from the answer `obj` of the wrapper of its body.
/// An answer of a shape that the bridge cannot read is a defect of the client.
fn decode_raw_task_result(py: Python<'_>, obj: &Py<PyAny>) -> RawTaskResult {
    let defect = |message: &str| task_client_end(ClientEnd::ClientDefect, message);
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return defect("task runner wrapper must return dict");
    };
    let Ok(kind) = req_str(d, "kind") else {
        return defect("task runner result missing 'kind'");
    };
    match kind.as_str() {
        "OK" => match d.get_item(pyo3::intern!(py, "output")).ok().flatten() {
            Some(val) => match extract_result_blocks(&val) {
                Some(blocks) => RawTaskResult::Ok(blocks),
                None => defect("task runner OK output must be bytes"),
            },
            None => defect("task runner OK missing 'output'"),
        },
        "DECLARED_ERROR" => {
            let subject = "task runner result DECLARED_ERROR";
            let code = required_text(d, "error_code", subject);
            let message = optional_text(d, "error_message", subject);
            let data = declared_error_data(d, subject);
            if let Some(built_in) = perennial_core::catalog::BuiltInCode::from_str_code(&code) {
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
                Err(refused) => panic!(
                    "client defect: task runner result DECLARED_ERROR has an invalid error code: {refused}"
                ),
            }
        }
        "STOP_REQUESTED" => RawTaskResult::StopRequested,
        "UNHANDLED" => {
            let msg = required_text(d, "message", "task runner result UNHANDLED");
            task_unhandled(&msg)
        }
        "ENCODE_RAISED" => task_client_end(
            ClientEnd::ResultEncodeRaised,
            &required_text(d, "message", "task runner result ENCODE_RAISED"),
        ),
        "CLIENT_DEFECT" => task_client_end(
            ClientEnd::ClientDefect,
            &required_text(d, "message", "task runner result CLIENT_DEFECT"),
        ),
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => match parse_body_outcome_end(failed_outcome, d)
        {
            Ok(end) => RawTaskResult::Err(end.into_task_error()),
            Err(refused) => defect(&refused),
        },
        other => defect(&format!("unknown task runner result kind {other:?}")),
    }
}

fn decode_stand_in_result(py: Python<'_>, obj: &Py<PyAny>) -> StandInResult {
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return stand_in_client_end(ClientEnd::ClientDefect, "stand-in wrapper must return dict");
    };
    let Ok(kind) = req_str(d, "kind") else {
        return stand_in_client_end(ClientEnd::ClientDefect, "stand-in result missing 'kind'");
    };
    match kind.as_str() {
        "OK" => match d.get_item(pyo3::intern!(py, "output")).ok().flatten() {
            Some(val) => match extract_output_vec(&val) {
                Some(bytes) => StandInResult::Completed(bytes),
                None => {
                    stand_in_client_end(ClientEnd::ClientDefect, "stand-in OK output must be bytes")
                }
            },
            None => stand_in_client_end(ClientEnd::ClientDefect, "stand-in OK missing 'output'"),
        },
        "DECLARED_ERROR" => StandInResult::Failed(StandInFailure {
            error_code: required_text(d, "error_code", "stand-in result DECLARED_ERROR"),
            error_message: optional_text(d, "error_message", "stand-in result DECLARED_ERROR"),
            error_data: optional_bytes(d, "error_data", "stand-in result DECLARED_ERROR"),
        }),
        "UNHANDLED" => {
            let msg = required_text(d, "message", "stand-in result UNHANDLED");
            stand_in_unhandled(&msg)
        }
        "ENCODE_RAISED" => stand_in_client_end(
            ClientEnd::ResultEncodeRaised,
            &required_text(d, "message", "stand-in result ENCODE_RAISED"),
        ),
        "CLIENT_DEFECT" => stand_in_client_end(
            ClientEnd::ClientDefect,
            &required_text(d, "message", "stand-in result CLIENT_DEFECT"),
        ),
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => match parse_body_outcome_end(failed_outcome, d)
        {
            Ok(end) => StandInResult::Failed(StandInFailure {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data().map(|b| b.to_vec()),
            }),
            Err(refused) => stand_in_client_end(ClientEnd::ClientDefect, &refused),
        },
        "STOP_REQUESTED" => StandInResult::StopRequested,
        other => stand_in_client_end(
            ClientEnd::ClientDefect,
            &format!("unknown stand-in result kind {other:?}"),
        ),
    }
}

fn decode_db_step_result(
    py: Python<'_>,
    obj: &Py<PyAny>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    let defect = |message: &str| Err(step_client_end(ClientEnd::ClientDefect, message));
    let bound = obj.bind(py);
    let Ok(d) = bound.cast::<PyDict>() else {
        return defect("database step wrapper must return dict");
    };
    let Ok(kind) = req_str(d, "kind") else {
        return defect("database step result missing 'kind'");
    };
    match kind.as_str() {
        "OK" => match d.get_item(pyo3::intern!(py, "output")).ok().flatten() {
            Some(val) => match extract_output_vec(&val) {
                Some(bytes) => returned_step_output(bytes),
                None => defect("database step OK output must be bytes"),
            },
            None => defect("database step OK missing 'output'"),
        },
        "DECLARED_ERROR" => Err(DatabaseStepBodyError::Declared {
            error_code: required_text(d, "error_code", "database step result DECLARED_ERROR"),
            error_message: optional_text(d, "error_message", "database step result DECLARED_ERROR"),
            error_data: optional_bytes(d, "error_data", "database step result DECLARED_ERROR"),
        }),
        "UNHANDLED" => Err(DatabaseStepBodyError::Unhandled(required_text(
            d,
            "message",
            "database step result UNHANDLED",
        ))),
        "ENCODE_RAISED" => Err(step_client_end(
            ClientEnd::ResultEncodeRaised,
            &required_text(d, "message", "database step result ENCODE_RAISED"),
        )),
        "CLIENT_DEFECT" => Err(step_client_end(
            ClientEnd::ClientDefect,
            &required_text(d, "message", "database step result CLIENT_DEFECT"),
        )),
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => match parse_body_outcome_end(failed_outcome, d)
        {
            Ok(end) => Err(DatabaseStepBodyError::Declared {
                error_code: end.code().as_str().to_owned(),
                error_message: Some(end.message()),
                error_data: end.error_data().map(|b| b.to_vec()),
            }),
            Err(refused) => defect(&refused),
        },
        "STOP_REQUESTED" => defect(
            "a database step body returned StopRequested: only the body of a task attempt can \
             stop at a stop request",
        ),
        other => defect(&format!("unknown database step result kind {other:?}")),
    }
}

fn decode_durable_returned(kind: &str, d: &Bound<'_, PyDict>) -> HostBodyEnd {
    match kind {
        "COMPLETED" => {
            returned_workflow_output(required_bytes(d, "output", "durable body result COMPLETED"))
        }
        "FAILED" => {
            let subject = "durable body result FAILED";
            let error_code = required_text(d, "error_code", subject);
            let error_message = optional_text(d, "error_message", subject);
            HostBodyEnd::Returned(DurableBodyResult::Failed {
                error_code,
                error_message,
                error_data: optional_bytes(d, "error_data", subject),
            })
        }
        "OUTPUT_ABOVE_STORED_MAXIMUM" => {
            HostBodyEnd::Returned(EndAboveStoredMaximum::Output.into_body_result())
        }
        kind @ "ERROR_DATA_ABOVE_STORED_MAXIMUM" => {
            let subject = format!("durable body result {kind}");
            let error_code = required_text(d, "error_code", &subject);
            let end = EndAboveStoredMaximum::ErrorData { error_code };
            HostBodyEnd::Returned(end.into_body_result())
        }
        "NEW_SEGMENT" => {
            let carry_bytes = required_bytes(d, "carry", "durable body result NEW_SEGMENT");
            let target_version =
                optional_i16(d, "target_version", "durable body result NEW_SEGMENT");
            HostBodyEnd::Returned(DurableBodyResult::NewSegment {
                carry_bytes,
                target_version,
            })
        }
        failed_outcome @ ("UNHANDLED_FAILED_OUTCOME"
        | "UNHANDLED_MAYBE_OUTCOME"
        | "FAILED_OUTCOME_RETURNED"
        | "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM") => match parse_body_outcome_end(failed_outcome, d)
        {
            Ok(end) => HostBodyEnd::Returned(end.into_body_result()),
            Err(refused) => HostBodyEnd::Raised {
                error_type: BoundedText::new("ValueError"),
                message: BoundedText::new(&refused),
            },
        },
        "YIELD" => HostBodyEnd::Returned(DurableBodyResult::Yield),
        "CANCELLED_BY_END_REQUEST" => {
            let command_id_str = required_text(
                d,
                "command_id",
                "durable body result CANCELLED_BY_END_REQUEST",
            );
            match Uuid::parse_str(&command_id_str) {
                Ok(command_id) => {
                    let cancelled = EndRunCancelled::of_command_id(command_id);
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
            error_type: BoundedText::new(&required_text(
                d,
                "error_type",
                "durable body result RAISED",
            )),
            message: BoundedText::new(&required_text(d, "message", "durable body result RAISED")),
        },
        "RETURN_REFUSED" => {
            let subject = "durable body result RETURN_REFUSED";
            refused_return(
                &required_text(d, "error_code", subject),
                &required_text(d, "message", subject),
            )
        }
        "RECORD_UNREADABLE" => {
            let record_text = required_text(d, "record", "durable body result RECORD_UNREADABLE");
            let Some(record) = UnreadableRecord::from_name(&record_text) else {
                return HostBodyEnd::Raised {
                    error_type: BoundedText::new("ValueError"),
                    message: BoundedText::new(&format!(
                        "durable body result RECORD_UNREADABLE names an unknown record {record_text:?}"
                    )),
                };
            };
            HostBodyEnd::RecordUnreadable {
                record,
                declared_type: BoundedText::new(&required_text(
                    d,
                    "declared_type",
                    "durable body result RECORD_UNREADABLE",
                )),
                cause: BoundedText::new(&required_text(
                    d,
                    "cause",
                    "durable body result RECORD_UNREADABLE",
                )),
            }
        }
        other => decode_durable_returned(other, d),
    }
}

fn classify_durable_py_err(py: Python<'_>, err: &PyErr) -> HostBodyEnd {
    let ty_name = match err.get_type(py).name() {
        Ok(name) => name.to_string_lossy().into_owned(),
        Err(read_error) => format!("<unreadable error type: {read_error}>"),
    };
    if ty_name == "_PerennialSuspend" {
        return HostBodyEnd::Suspended;
    }
    let msg = match err.value(py).str() {
        Ok(message) => message.to_string_lossy().into_owned(),
        Err(read_error) => format!("<unreadable error message: {read_error}>"),
    };
    HostBodyEnd::Raised {
        error_type: BoundedText::new(&ty_name),
        message: BoundedText::new(&msg),
    }
}

/// The end of a body that names a built-in code in its `DECLARED_ERROR` answer: the core decides it
/// (`task_body_built_in_end`). The client's own encoder always names the message of such an end; none is a
/// client defect.
fn body_built_in_end(
    code: perennial_core::catalog::BuiltInCode,
    message: Option<String>,
) -> RawTaskResult {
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
        error_code: TaskErrorCode::BuiltIn(perennial_core::host::BuiltInTaskCode::Operational(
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

/// The answer of a stand-in whose coroutine gave no value for `failure`, as
/// [`task_end_of_coro_failure`] gives it for a task body. Pure.
fn stand_in_end_of_coro_failure(failure: &CoroFailure) -> StandInResult {
    let text = failure.to_string();
    match client_end_of(failure) {
        Some(end) => stand_in_client_end(end, &text),
        None => stand_in_unhandled(&text),
    }
}

/// The answer of a stand-in that the client ended as `end`, with `message`:
/// the encode of its value raised, or the client met a defect. Pure.
fn stand_in_client_end(end: ClientEnd, message: &str) -> StandInResult {
    StandInResult::Failed(StandInFailure {
        error_code: end.code().as_str().to_owned(),
        error_message: Some(message.to_owned()),
        error_data: None,
    })
}

fn format_py_exception(exc: &Bound<'_, PyAny>) -> String {
    let msg = match exc.str() {
        Ok(message) => message.to_string_lossy().into_owned(),
        Err(read_error) => format!("<exception __str__ failed: {read_error}>"),
    };
    match exc.get_type().name() {
        Ok(name) => format!("{}: {msg}", name.to_string_lossy()),
        Err(read_error) => format!("<exception type name failed: {read_error}>: {msg}"),
    }
}

fn format_py_err(py: Python<'_>, err: &PyErr) -> String {
    format_py_exception(err.value(py))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::time::Duration;

    #[test]
    fn an_exception_whose_str_raises_reports_the_str_failure() {
        Python::initialize();
        Python::attach(|py| {
            let code = CString::new(
                "class Broken(Exception):\n    def __str__(self):\n        raise RuntimeError('boom')\nexc = Broken()\n",
            )
            .expect("cstr");
            let globals = PyDict::new(py);
            py.run(&code, Some(&globals), None).expect("define Broken");
            let exc = globals
                .get_item("exc")
                .expect("read exc")
                .expect("exc present");
            let formatted = format_py_exception(&exc);
            assert!(
                formatted.starts_with("Broken: <exception __str__ failed:"),
                "unexpected formatted exception: {formatted}"
            );
            assert!(formatted.contains("boom"), "{formatted}");
        });
    }

    /// The code of the end of a task answer. Pure.
    fn code_of(end: &RawTaskResult) -> Option<perennial_core::catalog::BuiltInCode> {
        match end {
            RawTaskResult::Err(error) => error.error_code.as_built_in_code(),
            RawTaskResult::Ok(_) | RawTaskResult::OverBound(_) | RawTaskResult::StopRequested => {
                None
            }
        }
    }

    /// The end of a wrapper answer `dict`, built from `entries`.
    fn task_end_of(entries: &[(&str, &str)]) -> RawTaskResult {
        Python::initialize();
        Python::attach(|py| {
            let dict = PyDict::new(py);
            for (key, value) in entries {
                dict.set_item(key, value).expect("set an entry");
            }
            decode_raw_task_result(py, &dict.into_any().unbind())
        })
    }

    /// The raise of the encode and a raise in the wrapper itself give their own
    /// codes, and so does an answer that the bridge cannot read: each ended
    /// `UNHANDLED_EXCEPTION` before.
    #[test]
    fn each_client_end_of_a_wrapper_answer_gives_its_own_code() {
        use perennial_core::catalog::BuiltInCode;
        for (kind, code) in [
            ("UNHANDLED", BuiltInCode::UnhandledException),
            ("ENCODE_RAISED", BuiltInCode::ResultEncodeRaised),
            ("CLIENT_DEFECT", BuiltInCode::AttemptLostClientDefect),
            ("NOT_A_KIND", BuiltInCode::AttemptLostClientDefect),
        ] {
            let end = task_end_of(&[("kind", kind), ("message", "why")]);
            assert_eq!(code_of(&end), Some(code), "{kind}");
        }
        assert_eq!(
            code_of(&task_end_of(&[("message", "no kind")])),
            Some(BuiltInCode::AttemptLostClientDefect)
        );
    }

    /// A stand-in of a TestRuntime answers as a body does: the raise of the
    /// encode and a raise in the wrapper keep their own codes, and an answer
    /// that the bridge cannot read is a defect of the client. Before, each of
    /// them ended `UNHANDLED_EXCEPTION`.
    #[test]
    fn each_client_end_of_a_stand_in_answer_gives_its_own_code() {
        let code_of = |entries: &[(&str, &str)]| {
            Python::initialize();
            Python::attach(|py| {
                let dict = PyDict::new(py);
                for (key, value) in entries {
                    dict.set_item(key, value).expect("set an entry");
                }
                match decode_stand_in_result(py, &dict.into_any().unbind()) {
                    StandInResult::Failed(failure) => Some(failure.error_code),
                    StandInResult::Completed(_) | StandInResult::StopRequested => None,
                }
            })
        };
        for (kind, code) in [
            ("UNHANDLED", "UNHANDLED_EXCEPTION"),
            ("ENCODE_RAISED", "RESULT_ENCODE_RAISED"),
            ("CLIENT_DEFECT", "ATTEMPT_LOST_CLIENT_DEFECT"),
            ("NOT_A_KIND", "ATTEMPT_LOST_CLIENT_DEFECT"),
        ] {
            assert_eq!(
                code_of(&[("kind", kind), ("message", "why")]).as_deref(),
                Some(code),
                "{kind}"
            );
        }
        assert_eq!(
            code_of(&[("message", "no kind")]).as_deref(),
            Some("ATTEMPT_LOST_CLIENT_DEFECT")
        );
    }

    /// A coroutine that never began ran no body, one whose answer was lost
    /// ended with its loop, and a failure of the bridge is a defect of the
    /// client. A raise and a cancel come from the body.
    #[test]
    fn a_coroutine_that_gave_no_value_ends_by_its_cause() {
        use perennial_core::catalog::BuiltInCode;
        for (failure, code) in [
            (
                CoroFailure::Raised("ValueError: no".to_owned()),
                BuiltInCode::UnhandledException,
            ),
            (CoroFailure::Cancelled, BuiltInCode::UnhandledException),
            (
                CoroFailure::NotBegun("the loop is closed".to_owned()),
                BuiltInCode::AttemptLostBeforeBodyStart,
            ),
            (
                CoroFailure::AnswerLost,
                BuiltInCode::AttemptLostAsChildProcessEnded,
            ),
            (
                CoroFailure::Defect("the factory panicked".to_owned()),
                BuiltInCode::AttemptLostClientDefect,
            ),
        ] {
            let text = failure.to_string();
            let end = task_end_of_coro_failure(&failure);
            assert_eq!(code_of(&end), Some(code), "{failure:?}");
            let (step_code, message) = match step_end_of_coro_failure(&failure) {
                DatabaseStepBodyError::ClientEnd { end, message } => (end.code(), message),
                DatabaseStepBodyError::Unhandled(message) => {
                    (BuiltInCode::UnhandledException, message)
                }
                other @ (DatabaseStepBodyError::Declared { .. }
                | DatabaseStepBodyError::Sql(_)
                | DatabaseStepBodyError::Outbox(_)
                | DatabaseStepBodyError::CallerStatement(_)) => {
                    panic!("an end that no coroutine failure gives: {other:?}")
                }
            };
            assert_eq!((step_code, message), (code, text));
        }
    }

    #[test]
    fn a_task_stop_requested_result_decodes_to_raw_stop_requested() {
        Python::initialize();
        Python::attach(|py| {
            let dict = PyDict::new(py);
            dict.set_item("kind", "STOP_REQUESTED").expect("set kind");
            let obj: Py<PyAny> = dict.into_any().unbind();
            assert!(
                matches!(
                    decode_raw_task_result(py, &obj),
                    RawTaskResult::StopRequested
                ),
                "expected RawTaskResult::StopRequested"
            );
        });
    }

    /// A call of a body, as a test polls it.
    type Call<T> = Pin<Box<dyn Future<Output = T> + Send>>;

    /// An asyncio loop that turns only when the test says, and the bodies that ran.
    struct TurnedLoop {
        names: Py<PyDict>,
        slot: EventLoopSlot,
    }

    impl TurnedLoop {
        fn new() -> Self {
            Python::initialize();
            let names = Python::attach(|py| {
                let names = PyDict::new(py);
                py.run(
                    c"
import asyncio
ran = []
loop = asyncio.new_event_loop()

async def body(name):
    ran.append(name)

async def answers(*_arguments):
    return {'kind': 'STOP_REQUESTED'}

def turns(number):
    for _ in range(number):
        loop.call_soon(loop.stop)
        loop.run_forever()
",
                    Some(&names),
                    None,
                )
                .expect("the code of the test runs");
                names.unbind()
            });
            let event_loop = Self::name(&names, "loop");
            let slot = EventLoopSlot::default();
            Python::attach(|py| slot.set(event_loop.bind(py))).expect("the loop takes a reader");
            Self { names, slot }
        }

        fn name(names: &Py<PyDict>, name: &str) -> Py<PyAny> {
            Python::attach(|py| {
                names
                    .bind(py)
                    .get_item(name)
                    .expect("the names are readable")
                    .expect("the code of the test makes the name")
                    .unbind()
            })
        }

        /// A call of the body `name`, which begins as `begin` says. `read` reads its
        /// value.
        fn call_read<T: Send + 'static>(
            &self,
            name: &'static str,
            begin: CoroBegin,
            read: ReadReturned<T>,
        ) -> Call<CoroAnswer<T>> {
            let body = Self::name(&self.names, "body");
            let slot = self.slot.clone();
            Box::pin(async move {
                let make_coro: CoroFactory = Box::new(move |py| body.bind(py).call1((name,)));
                run_on_loop(&slot, make_coro, read, None, None, begin).await
            })
        }

        /// A call of the body `name` that waits for its answer.
        fn call(&self, name: &'static str, begin: CoroBegin) -> Call<CoroAnswer<()>> {
            let mut call = self.call_read(name, begin, |_py, _returned| ());
            assert_eq!(answer_now(&mut call), None, "the body has not run");
            call
        }

        fn close(&self) {
            let event_loop = Self::name(&self.names, "loop");
            let _none =
                Python::attach(|py| event_loop.call_method0(py, "close")).expect("the loop closes");
        }

        fn turns(&self, number: u32) {
            let turns = Self::name(&self.names, "turns");
            let _none = Python::attach(|py| turns.call1(py, (number,))).expect("the loop turns");
        }

        fn ran(&self) -> Vec<String> {
            let ran = Self::name(&self.names, "ran");
            Python::attach(|py| ran.extract(py)).expect("a list of names")
        }
    }

    impl Drop for TurnedLoop {
        fn drop(&mut self) {
            self.close();
        }
    }

    /// The answer of `call`, when it is there.
    fn answer_now<T>(call: &mut Call<CoroAnswer<T>>) -> Option<CoroAnswer<T>> {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match call.as_mut().poll(&mut context) {
            std::task::Poll::Ready(answer) => Some(answer),
            std::task::Poll::Pending => None,
        }
    }

    /// Polls `call` once on a thread of the core, while this thread holds the
    /// interpreter. Gives it back with its answer, when that is there.
    fn polled_by_the_core<T: Send + 'static>(
        name: &str,
        mut call: Call<T>,
    ) -> (Call<T>, Option<T>) {
        let (polled, is_polled) = std::sync::mpsc::channel();
        let thread_of_the_core = Python::attach(|_py| {
            let thread = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().build();
                let runtime = runtime.expect("a runtime");
                let _inside = runtime.enter();
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                let answer = match call.as_mut().poll(&mut context) {
                    std::task::Poll::Ready(answer) => Some(answer),
                    std::task::Poll::Pending => None,
                };
                let _test_ended = polled.send(());
                (call, answer)
            });
            let without_the_interpreter = is_polled.recv_timeout(Duration::from_secs(20));
            assert!(
                without_the_interpreter.is_ok(),
                "{name}: the thread of the core waits for the interpreter"
            );
            thread
        });
        thread_of_the_core.join().expect("the thread ends")
    }

    /// The thread of the loop reads the value of a body, and a thread of the core
    /// starts the body and takes what was read.
    #[test]
    fn the_loop_reads_the_value_of_a_body() {
        let event_loop = TurnedLoop::new();
        let call = event_loop.call_read("body", CoroBegin::InATurn(None), |_py, _returned| {
            std::thread::current().id()
        });
        let (call, answer) = polled_by_the_core("the start", call);
        assert_eq!(answer, None);
        event_loop.turns(5);
        let (_call, answer) = polled_by_the_core("the answer", call);
        assert_eq!(
            answer,
            Some(Ok(std::thread::current().id())),
            "this thread turns the loop"
        );
    }

    /// The calls of an attempt whose body makes none.
    struct NoCalls;

    impl perennial_core::client::RelayCalls for NoCalls {
        fn call(
            &self,
            _call: perennial_core::operations::wire::WireCall,
        ) -> perennial_core::client::RelayFuture<'_> {
            panic!("the bodies of these tests make no call")
        }
    }

    fn attempt_of_a_child() -> AttemptHandle {
        AttemptHandle::relayed(perennial_core::client::RelayLink::new(Arc::new(NoCalls)))
    }

    /// Whether the Python code of a body answered a stop request, as `answers` does.
    type Answered = Call<bool>;

    /// Makes the call of one kind of an async body, whose Python code is the callable.
    type KindOfBody = fn(Py<PyAny>, EventLoopSlot) -> Answered;

    /// An async task in an attempt of its run.
    fn async_task(callable: Py<PyAny>, loop_slot: EventLoopSlot) -> Answered {
        use perennial_core::events::{AttemptNumber, MaxRetries};
        use perennial_core::host::attempt_scope::with_async_attempt;
        use perennial_core::host::running_body::run_work::InlineAttemptScope;
        let task = PyAsyncTask {
            task_name: "app.work".to_owned(),
            callable: Arc::new(callable),
            loop_slot,
        };
        let run = Uuid::from_u128(1);
        let facts = perennial_core::host::TaskAttempt::new(
            run,
            run,
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        );
        let scope = InlineAttemptScope::new(facts);
        Box::pin(async move {
            let body = with_async_attempt(attempt_of_a_child(), task.execute(Vec::new()));
            matches!(scope.run_body(body).await, RawTaskResult::StopRequested)
        })
    }

    fn async_stand_in(callable: Py<PyAny>, loop_slot: EventLoopSlot) -> Answered {
        let view = AttemptView {
            task_run_id: Uuid::from_u128(1),
            task_name: "app.work".to_owned(),
            attempt: 1,
            max_attempts: 1,
            workflow_run_id: None,
            retention_class_id: 1,
            input: Vec::new(),
            rerun_epoch: perennial_core::host::RerunEpoch::NotARerun,
            origin: perennial_core::host::AttemptOrigin::SentByCaller,
            root_origin: perennial_core::host::AttemptOrigin::SentByCaller,
            operation_key: Uuid::from_u128(1),
        };
        let answer = make_async_stand_in(callable, loop_slot)(attempt_of_a_child(), view);
        Box::pin(async move { matches!(answer.await, StandInResult::StopRequested) })
    }

    fn async_start_hook(callable: Py<PyAny>, loop_slot: EventLoopSlot) -> Answered {
        let hook = run_child_start_hook(callable, false, ChildStartFacts::Isolated, loop_slot);
        Box::pin(async move { hook.await.is_ok() })
    }

    /// What the async durable body and the async body of a database step share. Their
    /// own futures need the database of their wake-up.
    fn code_of_a_wake_up(callable: Py<PyAny>, loop_slot: EventLoopSlot) -> Answered {
        Box::pin(async move {
            let answer = run_wake_up_code_on_loop(
                &loop_slot,
                Uuid::from_u128(1),
                DURABLE_BODY,
                CoroBegin::AtOnce(None),
                move |py| callable.bind(py).call0(),
                |_py, _returned| (),
            );
            answer.await.is_ok()
        })
    }

    /// Each kind of an async body, with the code that the core calls: a thread of the
    /// core starts it and takes its answer while another thread holds the
    /// interpreter.
    #[test]
    fn no_async_body_takes_the_interpreter_on_a_thread_of_the_core() {
        let event_loop = TurnedLoop::new();
        let kinds: [(&str, KindOfBody); 4] = [
            ("the async task", async_task),
            ("the async stand-in of a task", async_stand_in),
            ("the async start hook", async_start_hook),
            ("the async code of a wake-up", code_of_a_wake_up),
        ];
        for (name, kind) in kinds {
            let answers = TurnedLoop::name(&event_loop.names, "answers");
            let body = kind(answers, event_loop.slot.clone());
            let (body, answer) = polled_by_the_core(name, body);
            assert_eq!(answer, None, "{name} has not run");
            event_loop.turns(5);
            let (_body, answer) = polled_by_the_core(name, body);
            assert_eq!(answer, Some(true), "{name}");
        }
    }

    /// The start that waits for its turn when the loop closes, the one that the loop
    /// has not seen, and the one that comes later: no body of them began.
    #[test]
    fn a_closed_loop_refuses_each_start() {
        let event_loop = TurnedLoop::new();
        let first = event_loop.call("first", CoroBegin::InATurn(None));
        let waits_for_its_turn = event_loop.call("waits for its turn", CoroBegin::InATurn(None));
        event_loop.turns(1);
        let not_seen = event_loop.call("not seen", CoroBegin::InATurn(None));
        event_loop.close();
        let comes_later =
            event_loop.call_read("comes later", CoroBegin::AtOnce(None), |_py, _returned| ());
        for mut call in [waits_for_its_turn, not_seen, comes_later] {
            let answer = answer_now(&mut call);
            assert!(
                matches!(answer, Some(Err(CoroFailure::NotBegun(_)))),
                "{answer:?}"
            );
        }
        assert!(event_loop.ran().is_empty());
        drop(first);
    }

    /// The turns of a loop are kept by a weak reference to it, and a number takes
    /// none.
    #[test]
    fn a_start_that_gets_no_turn_is_a_defect_that_names_its_cause() {
        Python::initialize();
        let (sender, mut answer) = oneshot::channel();
        let start = Box::new(CoroArrival {
            arrives: ArrivalPlace::InATurn,
            make_coro: Box::new(|_py| panic!("the body begins")),
            host_wait: None,
            occupant: None,
            place: Arc::new(Mutex::new(CoroPlace::NotStarted)),
            reply: Arc::new(ReadReply {
                read: |_py, _returned| (),
                answer: Mutex::new(Some(sender)),
            }),
            body_run: None,
        });
        Python::attach(|py| start.arrive(pyo3::types::PyInt::new(py, 1).as_any()))
            .expect("the answer names the failure");
        let answer = answer.try_recv();
        assert!(
            matches!(&answer, Ok(Err(CoroFailure::Defect(text))) if text.contains("weak reference")),
            "{answer:?}"
        );
    }

    #[test]
    fn a_panic_of_the_read_is_a_defect_that_names_its_cause() {
        let event_loop = TurnedLoop::new();
        let mut call = event_loop.call_read("body", CoroBegin::AtOnce(None), |_py, _returned| {
            panic!("the value has no name")
        });
        assert_eq!(answer_now::<()>(&mut call), None);
        event_loop.turns(3);
        let answer = answer_now(&mut call);
        assert!(
            matches!(&answer, Some(Err(CoroFailure::Defect(text))) if text.contains("the value has no name")),
            "{answer:?}"
        );
    }

    /// The coroutine of a call that ended while it waited for its turn never
    /// runs, and the start after it gets the turn.
    #[test]
    fn a_coroutine_whose_call_ended_while_it_waited_for_its_turn_never_runs() {
        let event_loop = TurnedLoop::new();
        let first = event_loop.call("first", CoroBegin::InATurn(None));
        let ended = event_loop.call("ended", CoroBegin::InATurn(None));
        let last = event_loop.call("last", CoroBegin::InATurn(None));
        event_loop.turns(1);
        assert!(
            event_loop.ran().is_empty(),
            "the first body steps in the next turn"
        );
        drop(ended);
        event_loop.turns(5);
        assert_eq!(event_loop.ran(), ["first", "last"]);
        drop((first, last));
    }

    /// The body of a database step holds an open transaction, so it begins before
    /// the bodies that wait for a turn.
    #[test]
    fn a_body_that_begins_at_once_waits_for_no_body_before_it() {
        let event_loop = TurnedLoop::new();
        let first = event_loop.call("first", CoroBegin::InATurn(None));
        let waits = event_loop.call("waits", CoroBegin::InATurn(None));
        let step = event_loop.call("step", CoroBegin::AtOnce(None));
        event_loop.turns(2);
        assert_eq!(event_loop.ran(), ["first", "step"]);
        event_loop.turns(3);
        assert_eq!(event_loop.ran(), ["first", "step", "waits"]);
        drop((first, waits, step));
    }
}
