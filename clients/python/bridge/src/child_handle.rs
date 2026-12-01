//! `CoreChildHandle`: the handle of a worker's child process, for the
//! writes of the child.
//!
//! A Python child builds it once, in the child, after its start, from its
//! init frame (`CoreChildHandle.from_init`): the core reads the database URL,
//! the connection settings and the pool of the child kind from the frame
//! (`horsies_core::child_handle_setup`), so the URL never becomes a Python
//! value of the child. The constructor from a producer manifest and the two
//! settings that only a child pool has (the connections it keeps open and
//! the ping at checkout) serves a caller that holds a manifest. Building it
//! starts nothing: the first call starts the core of the child process and
//! connects. A process forked without `exec` after the core started refuses
//! every call (`ForkedAfterCoreStart`), so the handle is never built before
//! the fork.

use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use horsies_core::db::KeptOpen;
use horsies_core::db::WorkDeadline;
use horsies_core::manifest::parse_producer_manifest;
use horsies_core::{child_handle_setup, PoolProfile};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use uuid::Uuid;

use crate::bridge::blocking::call_blocking;
use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::errors::ManifestRefused;
use crate::frames::InitFrameRecord;
use crate::handle::{checked_core, BrokerConnection};
use crate::operations::arguments::utc_instant;
use crate::operations::expiry_and_orphans::expire_owned_claim_operation;
use crate::operations::finalizing::{mark_finalizing_operation, marker_fence};
use crate::operations::start::{
    miss_path_deadline, start_attempt_operation, start_command, start_window,
};
use crate::operations::stop_before_start::{self_heal_of, stop_before_start_operation, stop_fence};

/// The pool profile of a child: `kept_open` connections kept open (0 keeps
/// none) and, with `check_at_checkout`, a ping of every pooled connection at
/// checkout. Pure.
fn child_profile(kept_open: u32, check_at_checkout: bool) -> PoolProfile {
    PoolProfile::Child {
        kept_open: match NonZeroU32::new(kept_open) {
            Some(kept) => KeptOpen::Connections(kept),
            None => KeptOpen::NoConnections,
        },
        check: check_at_checkout,
    }
}

/// The core handle of one worker's child process.
#[pyclass(module = "horsies._core", name = "CoreChildHandle", frozen)]
pub struct CoreChildHandle {
    connection: BrokerConnection,
}

#[pymethods]
impl CoreChildHandle {
    /// Build a child handle from the JSON text of the producer manifest of
    /// the child pool, the connections the pool keeps open (`kept_open`,
    /// Python `min_size`) and whether it pings each connection at checkout
    /// (`check_at_checkout`). Starts nothing. A refused manifest raises
    /// `ManifestRefused`. A `kept_open` above the pool size is refused at
    /// the first call, when the pool is built: `StartFailed` of the kind
    /// `UNCONFIRMED` (no statement ran).
    #[new]
    #[pyo3(signature = (manifest_json, *, kept_open, check_at_checkout))]
    fn new(manifest_json: &str, kept_open: u32, check_at_checkout: bool) -> PyResult<Self> {
        let manifest = parse_producer_manifest(manifest_json)
            .map_err(|refused| ManifestRefused::new_err((refused.field_path, refused.cause)))?;
        Ok(Self {
            connection: BrokerConnection::new(
                manifest,
                child_profile(kept_open, check_at_checkout),
            ),
        })
    }

    /// Build the child handle of the task child that `init` boots: the
    /// database URL, the connection settings and the pool of the child kind
    /// come from the frame (`min_size` kept open, `max_size` connections
    /// with no overflow, `check` as the ping at checkout). Starts nothing;
    /// the URL stays in the core. The init frame of a handler child raises
    /// `ValueError`: a handler child runs no task and has no child handle.
    #[staticmethod]
    fn from_init(init: &Bound<'_, InitFrameRecord>) -> PyResult<Self> {
        let setup = child_handle_setup(init.get().frame())
            .map_err(|refused| PyValueError::new_err(refused.to_string()))?;
        Ok(Self {
            connection: BrokerConnection::new(setup.manifest, setup.profile),
        })
    }

    /// Start one claimed task (`horsies_start_attempt`): `AttemptStarted`,
    /// `AttemptMissed`, `DeadlineBeforeStart`, or `StartFailed`. Writes, in
    /// one statement, checked out as reserved work. `deadline_in_ms` is the
    /// time left before the deadline of the run at the call, or `None` for a
    /// run with no deadline: when it has passed by the time the pool gives
    /// the connection, no statement runs. The call begins a start attempt
    /// (`START_ATTEMPT_BOUND`, 40 s): the checkout waits at most 30 s, and
    /// the statement gets a cancel request after 10 s or at the end of the
    /// attempt, so a start that waits on a row lock ends `StartFailed` and
    /// does not commit later. Blocking, for the isolated child and the
    /// seats of a shared thread child. A naive `claimed_at` raises
    /// `TypeError`.
    #[pyo3(signature = (
        task_id,
        *,
        worker_id,
        claimed_at,
        worker_pid,
        worker_hostname,
        deadline_in_ms
    ))]
    #[allow(clippy::too_many_arguments)]
    fn start_attempt(
        &self,
        py: Python<'_>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
        worker_pid: i32,
        worker_hostname: String,
        deadline_in_ms: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let claimed_at: DateTime<Utc> = utc_instant(claimed_at)?;
        let window = start_window(deadline_in_ms);
        let deadline = WorkDeadline::start_attempt();
        let command = start_command(task_id, worker_id, claimed_at, worker_pid, worker_hostname);
        let core = checked_core(py)?;
        call_blocking(
            py,
            core,
            "CoreChildHandle.start_attempt",
            CallKind::Write,
            start_attempt_operation(self.connection.clone(), command, window, deadline),
        )
    }

    /// The awaitable form of `start_attempt`, for a shared async child.
    #[pyo3(signature = (
        task_id,
        *,
        worker_id,
        claimed_at,
        worker_pid,
        worker_hostname,
        deadline_in_ms
    ))]
    #[allow(clippy::too_many_arguments)]
    fn start_attempt_async<'py>(
        &self,
        py: Python<'py>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
        worker_pid: i32,
        worker_hostname: String,
        deadline_in_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let claimed_at: DateTime<Utc> = utc_instant(claimed_at)?;
        let window = start_window(deadline_in_ms);
        let deadline = WorkDeadline::start_attempt();
        let command = start_command(task_id, worker_id, claimed_at, worker_pid, worker_hostname);
        let core = checked_core(py)?;
        call_async(
            py,
            core,
            "CoreChildHandle.start_attempt_async",
            CallKind::Write,
            start_attempt_operation(self.connection.clone(), command, window, deadline),
        )
    }

    /// Expire one claimed row of `worker_id` whose deadline passed before its
    /// start (`horsies_expire_owned_claim`, the miss path after a start that
    /// missed with `DEADLINE_PASSED`): `TaskRowEnded`, a refusal
    /// (`AttemptAlreadyApplied`, `AttemptLostClaim`,
    /// `AttemptSourceStateConflict`, `AttemptTaskAbsent`), or
    /// `AttemptWriteFailed`. Writes, in one statement, checked out as
    /// reserved work. `attempt_elapsed_ms` is the time since the start
    /// attempt began, as the caller measured it: the expiry ends by the end
    /// of that attempt, and an attempt with no time left sends nothing
    /// (`AttemptWriteFailed`, retryable). Blocking, for the isolated child
    /// and the seats of a shared thread child.
    #[pyo3(signature = (task_id, *, worker_id, attempt_elapsed_ms))]
    fn expire_owned_claim(
        &self,
        py: Python<'_>,
        task_id: Uuid,
        worker_id: String,
        attempt_elapsed_ms: u64,
    ) -> PyResult<Py<PyAny>> {
        let deadline = miss_path_deadline(attempt_elapsed_ms);
        let core = checked_core(py)?;
        call_blocking(
            py,
            core,
            "CoreChildHandle.expire_owned_claim",
            CallKind::Write,
            expire_owned_claim_operation(self.connection.clone(), task_id, worker_id, deadline),
        )
    }

    /// The awaitable form of `expire_owned_claim`, for a shared async child.
    #[pyo3(signature = (task_id, *, worker_id, attempt_elapsed_ms))]
    fn expire_owned_claim_async<'py>(
        &self,
        py: Python<'py>,
        task_id: Uuid,
        worker_id: String,
        attempt_elapsed_ms: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let deadline = miss_path_deadline(attempt_elapsed_ms);
        let core = checked_core(py)?;
        call_async(
            py,
            core,
            "CoreChildHandle.expire_owned_claim_async",
            CallKind::Write,
            expire_owned_claim_operation(self.connection.clone(), task_id, worker_id, deadline),
        )
    }

    /// Stop a claimed workflow task whose start missed
    /// (`horsies_workflow_task_stop_before_start`): `StoppedBeforeStart`,
    /// `ResumedBeforeStart`, or `StopBeforeStartFailed`. Writes, in one
    /// statement, checked out as reserved work. The function judges the task
    /// again under its own locks: the expiry, the abandon of a PAUSED
    /// workflow, the cancel of a CANCELLED one, a resume that came first,
    /// and, with `orphan_self_heal`, the cancel of a task that no node links
    /// live. `attempt_elapsed_ms` is the time since the start attempt began,
    /// as the caller measured it: the stop ends by the end of that attempt,
    /// and an attempt with no time left sends nothing
    /// (`StopBeforeStartFailed`, `UNCONFIRMED`). Blocking, for the isolated child
    /// and the seats of a shared thread child. A naive `claimed_at` raises
    /// `TypeError`.
    #[pyo3(signature = (task_id, *, worker_id, claimed_at, orphan_self_heal, attempt_elapsed_ms))]
    fn stop_workflow_task_before_start(
        &self,
        py: Python<'_>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
        orphan_self_heal: bool,
        attempt_elapsed_ms: u64,
    ) -> PyResult<Py<PyAny>> {
        let fence = stop_fence(worker_id, utc_instant(claimed_at)?);
        let deadline = miss_path_deadline(attempt_elapsed_ms);
        let core = checked_core(py)?;
        call_blocking(
            py,
            core,
            "CoreChildHandle.stop_workflow_task_before_start",
            CallKind::Write,
            stop_before_start_operation(
                self.connection.clone(),
                task_id,
                fence,
                self_heal_of(orphan_self_heal),
                deadline,
            ),
        )
    }

    /// The awaitable form of `stop_workflow_task_before_start`, for a shared
    /// async child.
    #[pyo3(signature = (task_id, *, worker_id, claimed_at, orphan_self_heal, attempt_elapsed_ms))]
    fn stop_workflow_task_before_start_async<'py>(
        &self,
        py: Python<'py>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
        orphan_self_heal: bool,
        attempt_elapsed_ms: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let fence = stop_fence(worker_id, utc_instant(claimed_at)?);
        let deadline = miss_path_deadline(attempt_elapsed_ms);
        let core = checked_core(py)?;
        call_async(
            py,
            core,
            "CoreChildHandle.stop_workflow_task_before_start_async",
            CallKind::Write,
            stop_before_start_operation(
                self.connection.clone(),
                task_id,
                fence,
                self_heal_of(orphan_self_heal),
                deadline,
            ),
        )
    }

    /// Write the finalizing marker of a run whose body ended
    /// (`horsies_mark_finalizing`): `FinalizingMarked`, `FinalizingNotHeld`,
    /// or `MarkFinalizingFailed`. Writes, in one statement, checked out as
    /// reserved work; the wait for the connection and the statement end
    /// within `FINALIZING_MARKER_BOUND` (10 s), and a marker cancelled at
    /// the bound is not written later. Blocking, for the isolated child and
    /// the seats of a shared thread child. A naive `claimed_at` raises
    /// `TypeError`.
    #[pyo3(signature = (task_id, *, worker_id, claimed_at))]
    fn mark_finalizing(
        &self,
        py: Python<'_>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let fence = marker_fence(worker_id, utc_instant(claimed_at)?);
        let core = checked_core(py)?;
        call_blocking(
            py,
            core,
            "CoreChildHandle.mark_finalizing",
            CallKind::Write,
            mark_finalizing_operation(self.connection.clone(), task_id, fence),
        )
    }

    /// The awaitable form of `mark_finalizing`, for a shared async child.
    #[pyo3(signature = (task_id, *, worker_id, claimed_at))]
    fn mark_finalizing_async<'py>(
        &self,
        py: Python<'py>,
        task_id: Uuid,
        worker_id: String,
        claimed_at: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let fence = marker_fence(worker_id, utc_instant(claimed_at)?);
        let core = checked_core(py)?;
        call_async(
            py,
            core,
            "CoreChildHandle.mark_finalizing_async",
            CallKind::Write,
            mark_finalizing_operation(self.connection.clone(), task_id, fence),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_pool_keeps_open_what_it_was_given_and_none_for_zero() {
        assert_eq!(
            child_profile(0, false),
            PoolProfile::Child {
                kept_open: KeptOpen::NoConnections,
                check: false
            }
        );
        assert_eq!(
            child_profile(2, true),
            PoolProfile::Child {
                kept_open: KeptOpen::Connections(NonZeroU32::new(2).expect("2 is above 0")),
                check: true
            }
        );
    }
}
