//! `CoreAttempt`: PyO3 wrapper around `horsies_core::client::AttemptHandle`
//! plus the facts of the attempt and the stop request of its run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use horsies_core::client::{AttemptHandle, ClientFamily, HeldFence};
use horsies_core::host::{
    end_path_step, enter_end_path, run_cancel_signal, AttemptOrigin, AttemptPlace, CancelCause,
    EndPathEntry, EndPathRefused, FencingToken, RootOrigin, RunCancelSignal, RunStopRequest,
    TaskAttempt, TestRunPlace,
};
use horsies_core::operations::wire::{WireCall, WireReply};
use horsies_core::operations::CallOrigin;
use horsies_core::refusal::RunId;
use horsies_core::testing::AttemptView;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyTuple};

use crate::bridge::blocking::{call_blocking_within, BlockingBound};
use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::errors::refusal_error;
use crate::process_core::core_for_call;
use crate::run_tasks::RunTasks;

/// Wire reply returned across PyO3: `(answered: bool, meta: bytes, values: bytes)`.
pub struct PyWireReply(pub WireReply);

impl<'py> IntoPyObject<'py> for PyWireReply {
    type Target = PyTuple;
    type Output = Bound<'py, PyTuple>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        match self.0 {
            WireReply::Answered { meta, values } => PyTuple::new(
                py,
                [
                    true.into_pyobject(py)?.to_owned().into_any(),
                    PyBytes::new(py, &meta).into_any(),
                    PyBytes::new(py, &values).into_any(),
                ],
            ),
            WireReply::Refused { meta } => PyTuple::new(
                py,
                [
                    false.into_pyobject(py)?.to_owned().into_any(),
                    PyBytes::new(py, &meta).into_any(),
                    PyBytes::new(py, &[]).into_any(),
                ],
            ),
        }
    }
}

#[derive(Clone)]
struct AttemptMeta {
    task_run_id: Option<String>,
    task_name: String,
    attempt: Option<i32>,
    max_attempts: Option<i32>,
    operation_key: Option<String>,
    workflow_run_id: Option<String>,
    worker_id: Option<i32>,
    retention_class_id: Option<i16>,
    fencing_token: Option<i64>,
    origin: Option<AttemptOrigin>,
    root_origin: Option<RootOrigin>,
}

fn required_i32(value: u64, what: &str) -> i32 {
    match i32::try_from(value) {
        Ok(number) => number,
        Err(err) => {
            panic!("client defect: the attempt meta {what} {value} does not fit i32: {err}")
        }
    }
}

/// The waits for a stop request that an async body has open.
enum StopWaits {
    /// The body runs: the asyncio futures of its waits that have not ended.
    OfRunningBody(Vec<Py<PyAny>>),
    /// The body ended: a wait that starts now is cancelled at once.
    BodyEnded,
}

/// Cancel the asyncio future `wait`, on the thread of its own loop: at once
/// when that loop runs here, else at the next turn of that loop.
fn cancel_wait(py: Python<'_>, wait: &Bound<'_, PyAny>) -> PyResult<()> {
    let own_loop = wait.call_method0("get_loop")?;
    let running = py
        .import("asyncio.events")?
        .call_method0("_get_running_loop")?;
    let _cancelled = match own_loop.is(&running) {
        true => wait.call_method0("cancel")?,
        false => own_loop.call_method1("call_soon_threadsafe", (wait.getattr("cancel")?,))?,
    };
    Ok(())
}

/// Attempt metadata and handle passed to a Python task body or stand-in.
#[pyclass(module = "horsies._core", frozen)]
pub struct CoreAttempt {
    handle: AttemptHandle,
    meta: AttemptMeta,
    /// The cancel signal of the run. None for the stand-in of a queued task:
    /// a test runtime stops no queued attempt.
    cancel_signal: Option<RunCancelSignal>,
    /// The run of an async body, whose work is on the event loop. None for
    /// the body of a thread, which is in its run on its own thread, and for a
    /// stand-in body.
    async_run: Option<Arc<RunTasks>>,
    stop_waits: Mutex<StopWaits>,
}

impl CoreAttempt {
    fn lock_stop_waits(&self) -> std::sync::MutexGuard<'_, StopWaits> {
        // Each change of the waits is one step; a panic while they were locked left valid waits.
        self.stop_waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Build from live child host scope (`run_task_attempt` + `run_cancel_signal`).
    /// `async_run` is the run of an async body.
    pub(crate) fn from_scope(
        handle: AttemptHandle,
        task_name: String,
        scope: Option<TaskAttempt>,
        cancel_signal: Option<RunCancelSignal>,
        async_run: Option<Arc<RunTasks>>,
    ) -> Self {
        let meta = match scope {
            Some(facts) => {
                let (worker_id, retention_class_id) = match facts.place() {
                    AttemptPlace::Claimed(p) => (Some(p.worker_id), Some(p.retention_class_id)),
                    AttemptPlace::TestRun(TestRunPlace::OfRuntimeRun { retention_class_id }) => {
                        (None, Some(retention_class_id))
                    }
                    AttemptPlace::TestRun(TestRunPlace::NoDatabase) => (None, None),
                };
                let workflow_run_id = match facts.origin() {
                    AttemptOrigin::SentByRun { run, .. } | AttemptOrigin::EndHookOf { run, .. } => {
                        Some(run.uuid().to_string())
                    }
                    AttemptOrigin::SentByCaller
                    | AttemptOrigin::ScheduledFire { .. }
                    | AttemptOrigin::RerunOf { .. } => None,
                };
                let attempt = required_i32(u64::from(facts.attempt().get()), "attempt");
                let max_attempts = required_i32(
                    u64::from(facts.max_retries().get().saturating_add(1)),
                    "max_attempts",
                );
                let fencing_token = fencing_token_number(facts.fencing_token());
                AttemptMeta {
                    task_run_id: Some(facts.task_id().to_string()),
                    task_name,
                    attempt: Some(attempt),
                    max_attempts: Some(max_attempts),
                    operation_key: Some(facts.operation_key()),
                    workflow_run_id,
                    worker_id,
                    retention_class_id,
                    fencing_token: Some(fencing_token),
                    origin: Some(facts.origin().clone()),
                    root_origin: Some(facts.root_origin().clone()),
                }
            }
            None => meta_from_fence(&handle, task_name),
        };
        Self {
            handle,
            meta,
            cancel_signal,
            async_run,
            stop_waits: Mutex::new(StopWaits::OfRunningBody(Vec::new())),
        }
    }

    /// Build from a `TestRuntime` stand-in `AttemptView`. Call it where the
    /// core calls the stand-in: a stand-in that runs as an inline step is there
    /// in the run of its step, and the attempt takes the cancel signal of that
    /// run.
    pub fn from_view(handle: AttemptHandle, view: &AttemptView) -> Self {
        Self {
            handle,
            meta: AttemptMeta {
                task_run_id: Some(view.task_run_id.to_string()),
                task_name: view.task_name.clone(),
                attempt: Some(i32::from(view.attempt)),
                max_attempts: Some(i32::from(view.max_attempts)),
                operation_key: Some(view.operation_key.to_string()),
                workflow_run_id: view.workflow_run_id.map(|u| u.to_string()),
                worker_id: None,
                retention_class_id: (view.retention_class_id != 0)
                    .then_some(view.retention_class_id),
                fencing_token: Some(fencing_token_number(view.fencing_token())),
                origin: Some(view.origin.clone()),
                root_origin: Some(view.root_origin.clone()),
            },
            cancel_signal: run_cancel_signal().ok(),
            async_run: None,
            stop_waits: Mutex::new(StopWaits::OfRunningBody(Vec::new())),
        }
    }
}

/// The number of the fencing token `token`. A token that does not fit is a defect: it is never cut or replaced.
fn fencing_token_number(token: FencingToken) -> i64 {
    match i64::try_from(token.value()) {
        Ok(number) => number,
        Err(err) => panic!(
            "client defect: the attempt meta fencing token {} does not fit i64: {err}",
            token.value()
        ),
    }
}

fn meta_from_fence(handle: &AttemptHandle, task_name: String) -> AttemptMeta {
    match handle.fence() {
        HeldFence::Here(CallOrigin::Attempt(queued)) => AttemptMeta {
            task_run_id: Some(queued.fence.task_run_id.to_string()),
            task_name,
            attempt: Some(i32::from(queued.fence.attempt)),
            max_attempts: None,
            operation_key: Some(queued.tree_root.to_string()),
            workflow_run_id: None,
            worker_id: Some(queued.fence.worker_id),
            retention_class_id: None,
            fencing_token: Some(queued.fence.claim_generation),
            origin: None,
            root_origin: None,
        },
        HeldFence::Here(CallOrigin::InlineStep(inline)) => AttemptMeta {
            task_run_id: Some(inline.step_task_run.uuid().to_string()),
            task_name,
            attempt: None,
            max_attempts: None,
            operation_key: Some(inline.step_task_run.uuid().to_string()),
            workflow_run_id: Some(inline.workflow_run.uuid().to_string()),
            worker_id: None,
            retention_class_id: None,
            fencing_token: None,
            origin: None,
            root_origin: None,
        },
        HeldFence::Here(CallOrigin::App) | HeldFence::InWorkerParent => AttemptMeta {
            task_run_id: None,
            task_name,
            attempt: None,
            max_attempts: None,
            operation_key: None,
            workflow_run_id: None,
            worker_id: None,
            retention_class_id: None,
            fencing_token: None,
            origin: None,
            root_origin: None,
        },
    }
}

#[pymethods]
impl CoreAttempt {
    #[getter]
    fn task_run_id(&self) -> Option<&str> {
        self.meta.task_run_id.as_deref()
    }

    #[getter]
    fn task_name(&self) -> &str {
        &self.meta.task_name
    }

    #[getter]
    fn attempt(&self) -> Option<i32> {
        self.meta.attempt
    }

    #[getter]
    fn max_attempts(&self) -> Option<i32> {
        self.meta.max_attempts
    }

    #[getter]
    fn operation_key(&self) -> Option<&str> {
        self.meta.operation_key.as_deref()
    }

    #[getter]
    fn workflow_run_id(&self) -> Option<&str> {
        self.meta.workflow_run_id.as_deref()
    }

    #[getter]
    fn worker_id(&self) -> Option<i32> {
        self.meta.worker_id
    }

    #[getter]
    fn retention_class_id(&self) -> Option<i16> {
        self.meta.retention_class_id
    }

    #[getter]
    fn fencing_token(&self) -> Option<i64> {
        self.meta.fencing_token
    }

    #[getter]
    fn origin<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        match &self.meta.origin {
            Some(o) => attempt_origin_to_py(py, o).map(Some),
            None => Ok(None),
        }
    }

    #[getter]
    fn root_origin<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        match &self.meta.root_origin {
            Some(RootOrigin::Known(o)) => attempt_origin_to_py(py, o).map(Some),
            Some(RootOrigin::NoLongerStored) => {
                let d = PyDict::new(py);
                d.set_item("kind", "NO_LONGER_STORED")?;
                Ok(Some(d))
            }
            None => Ok(None),
        }
    }

    /// The stop request that reached the attempt: the name of its cause, and
    /// the time at which it reached the run, in microseconds since the Unix
    /// epoch. `None` while no stop reached it.
    ///
    /// It reads the cancel signal of the run, so every thread and task of the
    /// body gets the same answer, and a cancel or a deadline that comes after
    /// the notice of a worker drain replaces that notice.
    fn stop_request(&self) -> Option<(&'static str, i64)> {
        let signal = self.cancel_signal.as_ref()?;
        match signal.stop_request() {
            RunStopRequest::Requested {
                cause,
                requested_at,
            } => Some((cancel_cause_name(cause), requested_at.timestamp_micros())),
            RunStopRequest::NotRequested | RunStopRequest::NotInARun => None,
        }
    }

    /// An asyncio future of the stop request, as [`Self::stop_request`] gives
    /// it, once one reaches the attempt; at once when one reached it before.
    /// The attempt of a stand-in that no stop reaches never settles it. A
    /// cancel of the future drops the wait, and [`Self::end_stop_waits`]
    /// cancels one that is open when the body ends.
    fn wait_stop_request_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let signal = self.cancel_signal.clone();
        let wait = call_async(
            py,
            core,
            "CoreAttempt.wait_stop_request_async",
            CallKind::Read,
            async move {
                let stop = match signal {
                    Some(signal) => signal.wait_stop_request().await,
                    None => std::future::pending().await,
                };
                (
                    cancel_cause_name(stop.cause),
                    stop.requested_at.timestamp_micros(),
                )
            },
        )?;
        let is_body_ended = match &mut *self.lock_stop_waits() {
            StopWaits::OfRunningBody(open) => {
                // A body can wait many times: only the open waits are kept.
                open.retain(|one| !is_done(one.bind(py)));
                open.push(wait.clone().unbind());
                false
            }
            StopWaits::BodyEnded => true,
        };
        if is_body_ended {
            cancel_wait(py, &wait)?;
        }
        Ok(wait)
    }

    /// The async body returned or raised: cancel its open waits for a stop
    /// request. Call it on the loop of the body, before its coroutine ends: a
    /// task that only waits then ends before the tasks that the body left are
    /// counted, and it costs no cancel grace.
    fn end_stop_waits(&self, py: Python<'_>) -> PyResult<()> {
        let waits = std::mem::replace(&mut *self.lock_stop_waits(), StopWaits::BodyEnded);
        match waits {
            StopWaits::OfRunningBody(open) => open
                .iter()
                .try_for_each(|wait| cancel_wait(py, wait.bind(py))),
            StopWaits::BodyEnded => Ok(()),
        }
    }

    /// The body returned a value or an error: ask the core whether the end
    /// path of the run, the encode of the result, may run. Call it before the
    /// encode, for a blocking body on its own thread.
    ///
    /// - `"ENTERED"`: the body returned first. The deadline of the run does
    ///   not apply from now on.
    /// - `"ALREADY_STOPPED"`: the deadline or a stop ended the run before. The
    ///   core drops what the body returned, so nothing is encoded.
    ///
    /// The stand-in of a queued task has no run: nothing ends it before its
    /// return. An async stand-in that runs as an inline step gets `"ENTERED"`
    /// after a stop too, and the core drops what it returned.
    fn enter_end_path(&self) -> &'static str {
        let entry = match &self.async_run {
            Some(run) => Ok(run.enter_end_path()),
            None => enter_end_path(),
        };
        match entry {
            Ok(EndPathEntry::Latched) | Err(EndPathRefused::NotInARun) => "ENTERED",
            Ok(EndPathEntry::AlreadyStopped { cause: _ }) => "ALREADY_STOPPED",
        }
    }

    /// Count one piece of the end path, the encode of the result, which
    /// `enter_end_path` let run. The parent sees the count grow, so a run
    /// whose encode takes long keeps its seat. A stop of the run changes nothing
    /// here: the core drops what the encode gives. A stand-in of a queued task
    /// has no run, and nothing is counted.
    fn end_path_step(&self) {
        const ONE_PIECE: u64 = 1;
        let _stop_or_no_run = match &self.async_run {
            Some(run) => Ok(run.end_path_step(ONE_PIECE)),
            None => end_path_step(ONE_PIECE),
        };
    }

    fn run_wire_async<'py>(
        &self,
        py: Python<'py>,
        meta: &[u8],
        values: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let handle = self.handle.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        call_async(
            py,
            core,
            "CoreAttempt.run_wire_async",
            CallKind::Write,
            async move { PyWireReply(Box::pin(handle.run_wire(call, ClientFamily::Python)).await) },
        )
    }

    fn run_wire_blocking(&self, py: Python<'_>, meta: &[u8], values: &[u8]) -> PyResult<Py<PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let handle = self.handle.clone();
        let call = WireCall {
            meta: meta.to_vec(),
            values: values.to_vec(),
        };
        call_blocking_within(
            py,
            core,
            "CoreAttempt.run_wire_blocking",
            CallKind::Write,
            BlockingBound::UntilTheOperationEnds,
            async move { PyWireReply(Box::pin(handle.run_wire(call, ClientFamily::Python)).await) },
        )
    }
}

/// Whether the asyncio future `wait` ended. A future that cannot say so is
/// kept as open: a second cancel changes nothing.
fn is_done(wait: &Bound<'_, PyAny>) -> bool {
    wait.call_method0("done")
        .and_then(|done| done.is_truthy())
        .unwrap_or(false)
}

fn attempt_origin_to_py<'py>(
    py: Python<'py>,
    origin: &AttemptOrigin,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    match origin {
        AttemptOrigin::SentByCaller => {
            d.set_item("kind", "SENT_BY_CALLER")?;
        }
        AttemptOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => {
            d.set_item("kind", "SCHEDULED_FIRE")?;
            d.set_item("schedule", schedule)?;
            d.set_item("fire_time_us", fire_time.timestamp_micros())?;
        }
        AttemptOrigin::SentByRun { run, step } => {
            d.set_item("kind", "SENT_BY_RUN")?;
            d.set_item("run_id", run.uuid().to_string())?;
            d.set_item("run_kind", run_id_kind(*run))?;
            d.set_item("step", *step)?;
        }
        AttemptOrigin::RerunOf { source } => {
            d.set_item("kind", "RERUN_OF")?;
            d.set_item("source_id", source.uuid().to_string())?;
            d.set_item("source_kind", run_id_kind(*source))?;
        }
        AttemptOrigin::EndHookOf { run, step } => {
            d.set_item("kind", "END_HOOK_OF")?;
            d.set_item("run_id", run.uuid().to_string())?;
            d.set_item("step", *step)?;
        }
    }
    Ok(d)
}

fn run_id_kind(id: RunId) -> &'static str {
    match id {
        RunId::Task(_) => "TASK",
        RunId::Workflow(_) => "WORKFLOW",
    }
}

fn cancel_cause_name(cause: CancelCause) -> &'static str {
    match cause {
        CancelCause::Deadline => "DEADLINE",
        CancelCause::Operator => "OPERATOR",
        CancelCause::WorkflowEnding => "WORKFLOW_RUN_ENDING",
        CancelCause::WorkflowStopSteps => "STOPPED_BY_WORKFLOW_CODE",
        CancelCause::RunCancel => "TASK_RUN_CANCEL_BY_RUN",
        CancelCause::ClaimLost => "CLAIM_LOST",
        CancelCause::WakeUpTimeLimit => "WAKE_UP_TIME_LIMIT",
        CancelCause::WorkerDraining => "WORKER_DRAINING",
    }
}
