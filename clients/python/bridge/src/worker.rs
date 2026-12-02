//! `prepare_worker` and `PreparedWorker`: the worker of one worker manifest,
//! which the core runs on the main thread (`horsies worker`).
//!
//! - `prepare_worker(manifest_json, *, host)`: pure; parses the manifest and
//!   picks and checks the profile. It starts no runtime. A manifest that the
//!   core refuses raises `ManifestRefused`, a defect of the client; a
//!   refused profile answers `WorkerProfileRefused` with Python's report
//!   lines.
//! - `PreparedWorker.run()`: the blocking run form of a service run: main
//!   thread only, the Python signal handlers run between the wait slices,
//!   and there is no total bound. It builds the worker and runs it until a
//!   stop request or a failure, then answers `WorkerStopped`,
//!   `WorkerBootFailed` or `WorkerFailed`. A prepared worker runs once.
//! - `PreparedWorker.request_stop()`: idempotent, any thread, returns at
//!   once. A request before the run ends the run after its start.
//! - `host.on_started()` runs once per run on the callback thread, after the
//!   start and before the first claim. An exception from it is logged at
//!   ERROR on `horsies.bridge`, and the worker runs on.
//! - `host.build_child_spec(request)` is the child spec source of the
//!   worker's workflow steps (the parent advances of phase 2, workflow
//!   recovery, phase-2 recovery): the core calls it on the callback thread
//!   for each sub-workflow child that a step starts, and it answers
//!   `ChildSpecBuilt` or `ChildSpecRefused` (`child_spec.rs`). A build that
//!   raised `KeyboardInterrupt` or `SystemExit` rolls its step back and asks
//!   the worker to stop; after the drain, `run` raises the same object
//!   again.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use horsies_core::worker_manifest::parse_worker_manifest;
use horsies_core::{
    run_end_of, ChildSpecFuture, ChildSpecRequest, ChildSpecSource, ChildSpecUnavailable,
    ClientFamily, OnStarted, ProcessExit, RunPhase, Worker, WorkerPlan, WorkerPlanRefused,
    WorkerRunEnd, WorkerStop,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;

use crate::bridge::callback_thread::python_call;
use crate::bridge::service_run::{refuse_off_main_thread, run_blocking, StopSignal};
use crate::child_spec::{PythonChildSpecSource, RaisedExceptions, RegisteredSource};
use crate::errors::{refusal_error, ManifestRefused};
use crate::handle::checked_core;
use crate::logging::RecordLevel;
use crate::process_core::{pure_call_refusal, Core};

/// The subject of the run, in its refusals and records.
const RUN_SUBJECT: &str = "PreparedWorker.run";

/// The subject of the start hook, in its failure records.
const ON_STARTED_SUBJECT: &str = "WorkerHost.on_started";

/// The profile of the manifest is refused: the profile set fails its checks,
/// or the start names no profile or an unknown one. `refusals` are the
/// lines of Python's report.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct WorkerProfileRefused {
    pub refusals: Vec<String>,
}

/// The run ended at a stop request. `exit_code` is the core's exit code of
/// the end (`WorkerRunEnd::exit`): `horsies worker` exits with it.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct WorkerStopped {
    pub exit_code: i32,
}

/// The start of the worker failed; it claimed nothing. `cause` is the wire
/// value of the core's boot cause; `message` names the subject and cause;
/// `exit_code` as above.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct WorkerBootFailed {
    pub cause: String,
    pub message: String,
    pub exit_code: i32,
}

/// The worker was ready, then failed; its running tasks drained first.
/// `cause` is the wire value of the core's failure cause; `exit_code` as
/// above.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct WorkerFailed {
    pub cause: String,
    pub message: String,
    pub exit_code: i32,
}

/// An advance to the release line `to_line` superseded the worker's line:
/// it stopped. `reason` is the wire value of the core's reason; `exit_code`
/// as above (82, "superseded; restart with backoff").
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct WorkerSuperseded {
    pub to_line: u16,
    pub reason: String,
    pub exit_code: i32,
}

/// The stop request is recorded.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct StopRequested {}

/// The plan of a prepared worker until its run takes it.
enum PlanSlot {
    Ready(Box<WorkerPlan>),
    Taken,
}

/// The worker of one worker manifest, not run yet.
#[pyclass(module = "horsies._core", name = "PreparedWorker", frozen)]
pub struct PreparedWorker {
    plan: Mutex<PlanSlot>,
    host: Arc<Py<PyAny>>,
    /// `host.build_child_spec`, the child spec source of the worker.
    build_child_spec: RegisteredSource,
    stop: WorkerStop,
}

/// What `prepare_worker` answers.
pub(crate) enum Prepared {
    Worker(PreparedWorker),
    ProfileRefused(WorkerProfileRefused),
}

impl<'py> IntoPyObject<'py> for Prepared {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Worker(worker) => worker.into_bound_py_any(py),
            Self::ProfileRefused(refused) => refused.into_bound_py_any(py),
        }
    }
}

/// How a run ended, as a record.
enum RunOutcome {
    Stopped(WorkerStopped),
    BootFailed(WorkerBootFailed),
    Failed(WorkerFailed),
    Superseded(WorkerSuperseded),
    /// A child build raised this `BaseException`; the worker stopped, and
    /// `run` raises it again.
    Interrupted(PyErr),
}

impl<'py> IntoPyObject<'py> for RunOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Stopped(stopped) => stopped.into_bound_py_any(py),
            Self::BootFailed(failed) => failed.into_bound_py_any(py),
            Self::Failed(failed) => failed.into_bound_py_any(py),
            Self::Superseded(superseded) => superseded.into_bound_py_any(py),
            Self::Interrupted(exception) => Err(exception),
        }
    }
}

/// Parse a worker manifest and pick its profile: `PreparedWorker` or
/// `WorkerProfileRefused`. Pure: no I/O, and it starts no runtime. `host`
/// has the methods `on_started()` and `build_child_spec(request)`.
///
/// Failure exits: `ManifestRefused` (a manifest field, or connection
/// settings that the broker config check refuses), `AttributeError` (a host
/// with no `build_child_spec`, a defect of the client),
/// `ForkedAfterCoreStart`, `CoreStopped`.
#[pyfunction]
#[pyo3(signature = (manifest_json, *, host))]
pub(crate) fn prepare_worker(manifest_json: &str, host: Bound<'_, PyAny>) -> PyResult<Prepared> {
    if let Some(refusal) = pure_call_refusal() {
        return Err(refusal_error(refusal));
    }
    let manifest = parse_worker_manifest(manifest_json)
        .map_err(|refused| ManifestRefused::new_err((refused.field_path, refused.cause)))?;
    let build_child_spec = host.getattr("build_child_spec")?;
    match WorkerPlan::of_manifest(&manifest) {
        Ok(plan) => Ok(Prepared::Worker(PreparedWorker {
            plan: Mutex::new(PlanSlot::Ready(Box::new(plan))),
            host: Arc::new(host.unbind()),
            build_child_spec: Arc::new(build_child_spec.unbind()),
            stop: WorkerStop::new(),
        })),
        Err(WorkerPlanRefused::Profile(refused)) => {
            Ok(Prepared::ProfileRefused(WorkerProfileRefused {
                refusals: refused.errors().iter().map(ToString::to_string).collect(),
            }))
        }
        Err(WorkerPlanRefused::ConnectionSettings { cause }) => {
            Err(ManifestRefused::new_err(("database".to_owned(), cause)))
        }
    }
}

#[pymethods]
impl PreparedWorker {
    /// Build the worker and run it until a stop request or a failure:
    /// `WorkerStopped`, `WorkerBootFailed` or `WorkerFailed`. Main thread
    /// only. Raises `NotMainThread` off the main thread, `RuntimeError` for
    /// a second run, and after the run ended the exception of a signal
    /// handler or the interrupt that a child build raised.
    fn run(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // Checked before the core starts and before the plan is taken, so a
        // refused call changes nothing.
        refuse_off_main_thread(py, RUN_SUBJECT)?;
        let core = checked_core(py)?;
        let plan = {
            let mut slot = self.plan.lock().unwrap_or_else(PoisonError::into_inner);
            match std::mem::replace(&mut *slot, PlanSlot::Taken) {
                PlanSlot::Ready(plan) => plan,
                PlanSlot::Taken => {
                    return Err(PyRuntimeError::new_err(format!(
                        "{RUN_SUBJECT}: this worker ran already"
                    )))
                }
            }
        };
        let signal = self.stop.clone();
        run_blocking(
            py,
            core,
            RUN_SUBJECT,
            &StopSignal::new(move || signal.request_stop()),
            run_operation(
                core,
                *plan,
                RunHost {
                    host: Arc::clone(&self.host),
                    build_child_spec: Arc::clone(&self.build_child_spec),
                },
                self.stop.clone(),
            ),
        )
    }

    /// Ask the run to stop. The claim loop ends, the children drain within
    /// the profile's drain timeout, and the run answers `WorkerStopped`.
    /// Idempotent; any thread; returns at once.
    fn request_stop(&self) -> StopRequested {
        self.stop.request_stop();
        StopRequested {}
    }
}

/// The host objects of one run.
struct RunHost {
    /// The host, for `on_started`.
    host: Arc<Py<PyAny>>,
    /// `host.build_child_spec`.
    build_child_spec: RegisteredSource,
}

/// `run`: build the worker of `plan` and run it to its end. An interrupt
/// that a child build raised comes before the end of the run.
async fn run_operation(
    core: &'static Core,
    plan: WorkerPlan,
    host: RunHost,
    stop: WorkerStop,
) -> RunOutcome {
    let source = Arc::new(StopOnInterrupt {
        source: PythonChildSpecSource::new(core, host.build_child_spec, RaisedExceptions::InRecord),
        stop: stop.clone(),
    });
    let shared = Arc::clone(&source);
    // The fail-closed exits 77 and 79 run the exit handlers of the process,
    // as before.
    let built = Worker::from_plan(plan, shared, ClientFamily::Python, ProcessExit::Standard).await;
    let end = match built {
        Ok(worker) => {
            worker
                .with_stop(&stop)
                .with_on_started(on_started_hook(core, host.host))
                .run_to_end()
                .await
        }
        Err(error) => {
            core.log().push_bridge_record(
                RecordLevel::Error,
                format!("{RUN_SUBJECT}: the worker did not build: {error}"),
            );
            run_end_of(Err(error), RunPhase::Starting)
        }
    };
    match source.source.take_interrupt() {
        Some(exception) => RunOutcome::Interrupted(exception),
        None => outcome_of(end),
    }
}

/// The child spec source of the worker: the host's `build_child_spec` on
/// the callback thread. A build that raised an interrupt asks the worker to
/// stop, as an interrupt in Python's worker ends its event loop; the run
/// raises the interrupt again after the drain. A build that raised an
/// `Exception` fails its step, whose record carries the type and the text,
/// and the worker runs on, as Python's finalize and recovery catch it.
struct StopOnInterrupt {
    source: PythonChildSpecSource,
    stop: WorkerStop,
}

impl ChildSpecSource for StopOnInterrupt {
    fn child_spec(&self, request: ChildSpecRequest) -> ChildSpecFuture<'_> {
        Box::pin(async move {
            let answer = self.source.child_spec(request).await;
            match &answer {
                Err(ChildSpecUnavailable::Interrupted { .. }) => self.stop.request_stop(),
                Ok(_)
                | Err(ChildSpecUnavailable::NotRun { .. })
                | Err(ChildSpecUnavailable::Raised { .. }) => {}
            }
            answer
        })
    }
}

/// The record of a run end, with the core's exit code of the end. Pure.
fn outcome_of(end: WorkerRunEnd) -> RunOutcome {
    let exit_code = end.exit().code();
    match end {
        WorkerRunEnd::Stopped => RunOutcome::Stopped(WorkerStopped { exit_code }),
        WorkerRunEnd::BootFailed { cause, message } => RunOutcome::BootFailed(WorkerBootFailed {
            cause: cause.as_str().to_owned(),
            message,
            exit_code,
        }),
        WorkerRunEnd::Failed { cause, message } => RunOutcome::Failed(WorkerFailed {
            cause: cause.as_str().to_owned(),
            message,
            exit_code,
        }),
        WorkerRunEnd::Superseded { to_line, reason } => RunOutcome::Superseded(WorkerSuperseded {
            to_line: to_line.get(),
            reason: reason.as_str().to_owned(),
            exit_code,
        }),
    }
}

/// The start hook of the worker: `host.on_started()` on the callback thread.
/// A failure is logged at ERROR and the worker runs on, as a failed heap
/// freeze does in Python.
fn on_started_hook(core: &'static Core, host: Arc<Py<PyAny>>) -> OnStarted {
    OnStarted::Call(Arc::new(
        move || -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let host = Arc::clone(&host);
            Box::pin(async move {
                let call = python_call(move |py: Python<'_>| -> PyResult<()> {
                    host.bind(py).call_method0("on_started").map(drop)
                });
                if let Err(failure) = core
                    .callbacks()
                    .call(ON_STARTED_SUBJECT.to_owned(), call)
                    .await
                {
                    core.log().push_bridge_record(
                        RecordLevel::Error,
                        format!("{failure}; the worker runs on"),
                    );
                }
            })
        },
    ))
}

#[cfg(test)]
mod tests {
    use horsies_core::{SupersededReason, WorkerBootCause, WorkerFailCause, RELEASE_LINE};

    use super::*;

    /// A superseded run end is `WorkerSuperseded` with its target line, the
    /// wire value of its reason, and the core's exit code 82.
    #[test]
    fn a_superseded_end_is_worker_superseded_with_its_target_and_exit_82() {
        for (reason, wire) in [
            (SupersededReason::AdvanceRequested, "ADVANCE_REQUESTED"),
            (
                SupersededReason::AdvancedWhileRunning,
                "ADVANCED_WHILE_RUNNING",
            ),
        ] {
            match outcome_of(WorkerRunEnd::Superseded {
                to_line: RELEASE_LINE,
                reason,
            }) {
                RunOutcome::Superseded(superseded) => {
                    assert_eq!(superseded.to_line, RELEASE_LINE.get());
                    assert_eq!(superseded.reason, wire);
                    assert_eq!(superseded.exit_code, 82);
                }
                RunOutcome::Stopped(_)
                | RunOutcome::BootFailed(_)
                | RunOutcome::Failed(_)
                | RunOutcome::Interrupted(_) => panic!("a superseded end is WorkerSuperseded"),
            }
        }
    }

    /// Each release line boot cause keeps its wire value and the core's
    /// exit code: 82 for a newer or superseding line, 1 for a line not
    /// advanced yet and for a recorded migration failure.
    #[test]
    fn a_release_line_boot_cause_keeps_its_wire_value_and_exit_code() {
        for (cause, wire, code) in [
            (WorkerBootCause::ReleaseLineNewer, "RELEASE_LINE_NEWER", 82),
            (
                WorkerBootCause::ReleaseLineSuperseded,
                "RELEASE_LINE_SUPERSEDED",
                82,
            ),
            (
                WorkerBootCause::ReleaseLineNotYetAdvanced,
                "RELEASE_LINE_NOT_YET_ADVANCED",
                1,
            ),
            (
                WorkerBootCause::ReleaseLineMigrationFailed,
                "RELEASE_LINE_MIGRATION_FAILED",
                1,
            ),
        ] {
            match outcome_of(WorkerRunEnd::BootFailed {
                cause,
                message: "line".to_owned(),
            }) {
                RunOutcome::BootFailed(failed) => {
                    assert_eq!(failed.cause, wire);
                    assert_eq!(failed.exit_code, code);
                }
                RunOutcome::Stopped(_)
                | RunOutcome::Failed(_)
                | RunOutcome::Superseded(_)
                | RunOutcome::Interrupted(_) => panic!("a failed start is WorkerBootFailed"),
            }
        }
    }

    /// A stop exits 0; a failure after the start exits 1, the line that
    /// moved back and the recorded failure of the advance to it included.
    #[test]
    fn a_stop_and_a_failure_carry_the_core_exit_code() {
        match outcome_of(WorkerRunEnd::Stopped) {
            RunOutcome::Stopped(stopped) => assert_eq!(stopped.exit_code, 0),
            RunOutcome::BootFailed(_)
            | RunOutcome::Failed(_)
            | RunOutcome::Superseded(_)
            | RunOutcome::Interrupted(_) => panic!("a stop is WorkerStopped"),
        }
        match outcome_of(WorkerRunEnd::Failed {
            cause: WorkerFailCause::ReleaseLineNotYetAdvanced,
            message: "moved back".to_owned(),
        }) {
            RunOutcome::Failed(failed) => {
                assert_eq!(failed.cause, "RELEASE_LINE_NOT_YET_ADVANCED");
                assert_eq!(failed.exit_code, 1);
            }
            RunOutcome::Stopped(_)
            | RunOutcome::BootFailed(_)
            | RunOutcome::Superseded(_)
            | RunOutcome::Interrupted(_) => panic!("a failure is WorkerFailed"),
        }
        match outcome_of(WorkerRunEnd::Failed {
            cause: WorkerFailCause::ReleaseLineMigrationFailed,
            message: "the advance migration failed".to_owned(),
        }) {
            RunOutcome::Failed(failed) => {
                assert_eq!(failed.cause, "RELEASE_LINE_MIGRATION_FAILED");
                assert_eq!(failed.exit_code, 1);
            }
            RunOutcome::Stopped(_)
            | RunOutcome::BootFailed(_)
            | RunOutcome::Superseded(_)
            | RunOutcome::Interrupted(_) => panic!("a failure is WorkerFailed"),
        }
    }
}
