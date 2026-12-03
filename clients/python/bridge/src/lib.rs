//! `horsies._core`: the extension module through which Python calls
//! horsies-core.
//!
//! Rules of the module:
//! - Importing it starts nothing: no runtime, no thread, no connection.
//! - The first core operation of a process starts one tokio runtime and one
//!   log forwarder thread (`process_core`).
//! - A blocking call runs the operation on the calling thread with the GIL
//!   released and checks signals every 100 ms; an async call returns an
//!   asyncio future that the loop's completion queue sets (`bridge`). No
//!   runtime thread takes the GIL.
//! - A service run (a worker, the scheduler loop) ends at a stop request and
//!   has no total bound (`bridge::service_run`).
//! - A Python callback of the core runs on the process's one callback
//!   thread, started at the first callback (`bridge::callback_thread`).
//! - A panic in an operation raises `PanicException` (a `BaseException`); a
//!   panic in a core background task stops the core in this process, or
//!   aborts a worker process (`set_panic_rule`).
//! - A process forked without `exec` after the core started refuses every
//!   core call with `ForkedAfterCoreStart`.
//! - Core log events reach Python `logging` through a bounded channel and one
//!   forwarder thread (`logging`).
//! - A `CoreHandle` is built once from a typed manifest (`handle`).
//! - A `CoreScheduler` runs the scheduler of a scheduler manifest on the
//!   broker of a `CoreHandle` (`scheduler`).
//! - The Python child program and the preload process speak the core's
//!   parent-child frame codec through pure calls (`frames`).
//! - `prepare_worker` builds the worker of a worker manifest, and
//!   `PreparedWorker.run` runs it on the main thread (`worker`).
//! - `prepare_fleet_metrics` builds the fleet metrics server of a
//!   `CoreHandle`, and `FleetMetricsServer.run` serves it on the main thread
//!   (`fleet_metrics`).
//! - A `MonitoringHandler` serves the monitoring web app of a `CoreHandle`
//!   for the FastAPI mount of `create_monitoring_app` (`web_handler`).
//! - An operation that answers with a value of a core error catalog returns
//!   the generated class of `horsies._catalog`, built here
//!   (`catalog_errors`).

mod bridge;
mod catalog_errors;
mod child_handle;
mod child_spec;
mod core_failures;
mod encode;
mod errors;
mod fleet_metrics;
mod frames;
mod handle;
mod logging;
mod operations;
mod process_core;
mod records;
mod scheduler;
#[cfg(all(test, not(target_env = "musl")))]
mod test_allocator;
mod web_handler;
mod worker;

use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use pyo3::exceptions::PyValueError;

use horsies_core::core::task::crash_rule::CrashRule;

use crate::process_core::{CoreStatus, PanicRule};

/// The allocator of musl targets (see `Cargo.toml`).
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The allocator of the test binary off musl: the system allocator, with a
/// count of the heap bytes that each thread holds (`test_allocator`).
#[cfg(all(test, not(target_env = "musl")))]
#[global_allocator]
static GLOBAL_ALLOCATOR: test_allocator::CountingAllocator = test_allocator::CountingAllocator;

/// The state of the core in this process: `not_started`, `running`,
/// `stopped` or `inherited`. Starts nothing.
#[pyfunction]
fn core_state() -> &'static str {
    match process_core::core_status() {
        CoreStatus::NotStarted => "not_started",
        CoreStatus::Running => "running",
        CoreStatus::Stopped => "stopped",
        CoreStatus::Inherited => "inherited",
    }
}

/// The refusal of a task id mint: the cause from the core's UUIDv7 source.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub(crate) struct IdMintRefused {
    pub(crate) cause: String,
}

/// A minted task id, or the refusal.
enum MintOutcome {
    Minted(Uuid),
    Refused(IdMintRefused),
}

impl<'py> IntoPyObject<'py> for MintOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Minted(task_id) => task_id.into_bound_py_any(py),
            Self::Refused(refused) => refused.into_bound_py_any(py),
        }
    }
}

/// Mint a new task id (UUIDv7): `uuid.UUID` or `IdMintRefused`. Pure: no
/// I/O, and it starts no runtime; the fork and stop rules still apply.
#[pyfunction]
fn mint_task_id() -> PyResult<MintOutcome> {
    if let Some(refusal) = process_core::pure_call_refusal() {
        return Err(errors::refusal_error(refusal));
    }
    Ok(match horsies_core::mint_task_id() {
        Ok(task_id) => MintOutcome::Minted(task_id),
        Err(error) => MintOutcome::Refused(IdMintRefused {
            cause: error.to_string(),
        }),
    })
}

/// The files of the baseline migration (version 1000) as `(file name, text)`
/// pairs, in the order they run. The texts are compiled into this module from
/// `core/baseline/`. Pure: no I/O, and it starts no runtime.
#[pyfunction]
fn baseline_sql_files() -> Vec<(&'static str, &'static str)> {
    horsies_core::BASELINE_SQL_FILE_TEXTS.to_vec()
}

/// Every SQL file of the migration chain as `(migration version, file name,
/// text)`, in the order they run: the files of migration 1000, then one file
/// per later migration (`horsies_core::migration_sql_file_texts`). A test
/// harness installs the schema of this build by running each text in this
/// order. Pure: no I/O, and it starts no runtime.
#[pyfunction]
fn migration_sql_files() -> Vec<(i64, &'static str, &'static str)> {
    horsies_core::migration_sql_file_texts()
}

/// Set what a panic in a core background task does in this process:
/// `'STOP_CORE'` (the default: the core stops, every later call raises
/// `CoreStopped`) or `'ABORT_PROCESS'` (a worker process: the panic is logged
/// and the process aborts). The entry point calls it before the first core
/// call. The rule in force again changes nothing; another rule raises
/// `PanicRuleFixed` once a rule was set or the core started.
#[pyfunction]
fn set_panic_rule(rule: &str) -> PyResult<()> {
    let rule = match rule {
        "STOP_CORE" => PanicRule::StopCore,
        "ABORT_PROCESS" => PanicRule::AbortProcess,
        other => {
            return Err(PyValueError::new_err(format!(
                "rule must be 'STOP_CORE' or 'ABORT_PROCESS', not {other:?}"
            )))
        }
    };
    process_core::set_panic_rule(rule).map_err(errors::panic_rule_error)
}

/// Why the core refuses `template` as the trace link template of the
/// monitoring page (the rule that does not hold), or `None` when it accepts
/// it. Pure: no I/O, and it starts no runtime.
#[pyfunction]
fn trace_link_refusal(template: &str) -> Option<String> {
    horsies_core::web::TraceLinkTemplate::parse(template)
        .err()
        .map(|refused| refused.to_string())
}

/// The crash rule of a task whose crash is not retried: the task ends
/// `FAILED` on the crash. `line` is the text that `horsies check` prints
/// after the task name.
#[pyclass(module = "horsies._core", frozen, get_all)]
struct EndsFailed {
    line: String,
}

/// The crash rule of a task whose crash is retried: a crash starts a new
/// attempt, up to `attempts` attempts in all (2 to 21). `line` is the text
/// that `horsies check` prints after the task name.
#[pyclass(module = "horsies._core", frozen, get_all)]
struct RetriedUpTo {
    attempts: Py<AttemptCount>,
    line: String,
}

/// The attempts of a task whose crash is retried: `value` is 2 to 21
/// (`max_retries + 1`).
#[pyclass(module = "horsies._core", frozen, get_all)]
struct AttemptCount {
    value: u32,
}

/// The crash rule of the task whose stored task options text is
/// `task_options` (`None`: a row with no options), read as the worker reads
/// it: `EndsFailed` or `RetriedUpTo`. Pure: no I/O, and it starts no
/// runtime.
#[pyfunction]
fn crash_rule_of_stored_options(py: Python<'_>, task_options: Option<&str>) -> PyResult<Py<PyAny>> {
    let rule = CrashRule::of_stored_options(task_options);
    let line = rule.to_string();
    match rule {
        CrashRule::EndsFailed => Py::new(py, EndsFailed { line })?.into_py_any(py),
        CrashRule::RetriedUpTo(attempts) => Py::new(
            py,
            RetriedUpTo {
                attempts: Py::new(
                    py,
                    AttemptCount {
                        value: attempts.get(),
                    },
                )?,
                line,
            },
        )?
        .into_py_any(py),
    }
}

/// Why the core refuses the key horizon of `horizon_micros` microseconds for
/// task `task_name`, whose history record has the class
/// `retention_class_key` (`None`: kept forever): the text of the refusal
/// when the horizon is above the period of the class, `None` when it is at
/// most that period (`horsies_core::check_key_horizon`). A horizon outside 1
/// microsecond to 1825 days and a text that is not a class key raise
/// `ValueError`: the client checks both first. Pure.
#[pyfunction]
#[pyo3(signature = (task_name, horizon_micros, retention_class_key))]
fn key_horizon_refusal(
    task_name: &str,
    horizon_micros: u64,
    retention_class_key: Option<&str>,
) -> PyResult<Option<String>> {
    let horizon = horsies_core::KeyHorizon::from_micros(horizon_micros)
        .map_err(|refused| PyValueError::new_err(refused.to_string()))?;
    let retention = match retention_class_key {
        None => horsies_core::EnqueueRetention::Forever,
        Some(key) => horsies_core::EnqueueRetention::from_class_key(key)
            .map_err(|refused| PyValueError::new_err(refused.to_string()))?,
    };
    Ok(
        horsies_core::check_key_horizon(task_name, horizon, retention)
            .err()
            .map(|refused| refused.to_string()),
    )
}

/// The text of the key horizon of `horizon_micros` microseconds, as `horsies
/// check` prints it in every client: the count in the largest whole unit
/// (`d`, `h`, `min`, `s`, else `µs`). A horizon outside 1 microsecond to
/// 1825 days raises `ValueError`. Pure.
#[pyfunction]
fn key_horizon_text(horizon_micros: u64) -> PyResult<String> {
    horsies_core::KeyHorizon::from_micros(horizon_micros)
        .map(|horizon| horizon.to_string())
        .map_err(|refused| PyValueError::new_err(refused.to_string()))
}

/// Read the effective level of every `horsies` logger again, after a change
/// of the logging configuration. Does nothing before the core started; the
/// start reads the levels.
#[pyfunction]
fn refresh_log_levels(py: Python<'_>) -> PyResult<()> {
    match process_core::running_core() {
        Some(core) => core.log().refresh_levels(py),
        None => Ok(()),
    }
}

#[pymodule]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<handle::CoreHandle>()?;
    module.add_class::<child_spec::ChildSpecRequestRecord>()?;
    module.add_class::<child_spec::ChildSpecSourceRow>()?;
    module.add_class::<child_spec::ChildSpecBuilt>()?;
    module.add_class::<child_spec::ChildSpecRefused>()?;
    module.add_class::<operations::workflow_start::WorkflowStartRequest>()?;
    module.add_class::<operations::workflow_start::WorkflowStarted>()?;
    module.add_class::<operations::workflow_start::WorkflowExists>()?;
    module.add_class::<operations::workflow_resume::WorkflowResumed>()?;
    module.add_class::<operations::workflow_resume::WorkflowNotPaused>()?;
    module.add_class::<operations::workflow_phase2::NodeFinishRequest>()?;
    module.add_class::<operations::workflow_phase2::NodeFinishedRecord>()?;
    module.add_class::<operations::workflow_phase2::NodeFinishFailed>()?;
    module.add_class::<operations::workflow_phase2::ParentsAdvanced>()?;
    module.add_class::<operations::workflow_phase2::ParentAdvanceStoppedRecord>()?;
    module.add_class::<operations::workflow_phase2_recovery::Phase2RecoveryRecord>()?;
    module.add_class::<operations::workflow_phase2_recovery::Phase2RecoveryFailed>()?;
    module.add_class::<operations::workflow_recovery::RecoveryCaseRecord>()?;
    module.add_class::<operations::workflow_recovery::RecoveryPassRecord>()?;
    module.add_class::<operations::workflow_recovery::RecoveryPassFailed>()?;
    module.add_class::<operations::claim_settle::SettleRequest>()?;
    module.add_class::<operations::claim_settle::ClaimsSettled>()?;
    module.add_class::<operations::claim_settle::SettleFailed>()?;
    module.add_class::<child_handle::CoreChildHandle>()?;
    module.add_class::<scheduler::CoreScheduler>()?;
    module.add_class::<records::DatabasePingRecord>()?;
    module.add_class::<records::HandleClosed>()?;
    module.add_class::<operations::connectivity::ConnectivityPassed>()?;
    module.add_class::<operations::connectivity::ConnectivityRefused>()?;
    module.add_class::<operations::installation::InstallationRecorded>()?;
    module.add_class::<operations::installation::InstallationNotRecorded>()?;
    module.add_class::<operations::installation::NoInstallationTable>()?;
    module.add_class::<operations::installation::InstallationReset>()?;
    module.add_class::<operations::installation::InstallationCurrentDiffers>()?;
    module.add_class::<operations::installation::InstallationQueryFailed>()?;
    module.add_class::<operations::installation::InstallationResetOutcomeUnknown>()?;
    module.add_class::<operations::upgrade::UpgradeDone>()?;
    module.add_class::<operations::upgrade::UpgradeRefused>()?;
    module.add_class::<operations::worker_connections::WorkerConnectionError>()?;
    module.add_class::<IdMintRefused>()?;
    module.add_class::<operations::arguments::StartNow>()?;
    module.add_class::<operations::arguments::StartAfterDelay>()?;
    module.add_class::<operations::arguments::StartAt>()?;
    module.add_class::<operations::arguments::NoTraceCarrier>()?;
    module.add_class::<operations::arguments::TraceCarrier>()?;
    module.add_class::<operations::cancel::TaskCancelledRecord>()?;
    module.add_class::<operations::attempt_records::AttemptAlreadyApplied>()?;
    module.add_class::<operations::attempt_records::AttemptLostClaim>()?;
    module.add_class::<operations::attempt_records::AttemptSourceStateConflict>()?;
    module.add_class::<operations::attempt_records::AttemptTaskAbsent>()?;
    module.add_class::<operations::attempt_records::AttemptWriteFailed>()?;
    module.add_class::<operations::attempt_records::PhaseTwoOwedRecord>()?;
    module.add_class::<operations::claim::ClaimPassRequest>()?;
    module.add_class::<operations::claim::ClaimedRowRecord>()?;
    module.add_class::<operations::claim::ClaimPassRecord>()?;
    module.add_class::<operations::claim::ClaimPassFailed>()?;
    module.add_class::<operations::coverage::CoverageRequestArgument>()?;
    module.add_class::<operations::coverage::InstallCoverageArgument>()?;
    module.add_class::<operations::coverage::CoveredForeverRecord>()?;
    module.add_class::<operations::coverage::CoveredUntilRecord>()?;
    module.add_class::<operations::coverage::CoverageEnsuredRecord>()?;
    module.add_class::<operations::coverage::CoverageEnsureFailedRecord>()?;
    module.add_class::<operations::coverage::CoverageFailed>()?;
    module.add_class::<operations::pruning::PrunePassRecord>()?;
    module.add_class::<operations::pruning::PruneFailed>()?;
    module.add_class::<operations::rerun::RerunCommandArgument>()?;
    module.add_class::<operations::rerun::RerunPolicyArgument>()?;
    module.add_class::<operations::rerun::PreparedStatementRecord>()?;
    module.add_class::<operations::rerun_in::RerunInReadPrepared>()?;
    module.add_class::<operations::rerun_in::RerunInWritePrepared>()?;
    module.add_class::<operations::rerun_in::RerunInValidationFailedRecord>()?;
    module.add_class::<operations::rerun_in::RerunSourceLiveRecord>()?;
    module.add_class::<operations::rerun_in::RerunSourceAbsentRecord>()?;
    module.add_class::<operations::rerun_in::RerunSourceCorruptRecord>()?;
    module.add_class::<operations::rerun_in::RerunNotEligibleRecord>()?;
    module.add_class::<operations::rerun_in::RerunInputUnavailableRecord>()?;
    module.add_class::<operations::rerun_in::RerunInputCorruptRecord>()?;
    module.add_class::<operations::rerun_in::RerunKeyConflictRecord>()?;
    module.add_class::<operations::rerun_in::RerunClassNotRegisteredRecord>()?;
    module.add_class::<operations::rerun_in::RerunInRefusedRecord>()?;
    module.add_class::<operations::rerun_in::RerunInClientFamilyMismatchRecord>()?;
    module.add_class::<operations::rerun_in::RerunInUnknownStoredFamilyRecord>()?;
    module.add_class::<operations::rerun_in::RerunInIdempotencyKeyRefusedRecord>()?;
    module.add_class::<operations::rerun_in::RerunInRetryCodeNotDeclaredRecord>()?;
    module.add_class::<operations::rerun_in::RerunInTaskNotRegisteredRecord>()?;
    module.add_class::<operations::rerun_in::RerunCommandEnqueuedRecord>()?;
    module.add_class::<operations::rerun_in::RerunCommandKeyReplayedRecord>()?;
    module.add_class::<operations::send_in::DeclaredAppDatabaseRecord>()?;
    module.add_class::<operations::send_in::AppDatabaseNotDeclaredRecord>()?;
    module.add_class::<operations::send_in::SendInPrepared>()?;
    module.add_class::<operations::send_in::SendInHandleFailed>()?;
    module.add_class::<operations::send_in::SendInRefusalStands>()?;
    module.add_class::<operations::send_in::SendInQueued>()?;
    module.add_class::<operations::send_in::SendInKeyConflict>()?;
    module.add_class::<operations::send_in::SendInClassNotRegistered>()?;
    module.add_class::<operations::send_in::SendInLineNewer>()?;
    module.add_class::<operations::send_in::SendInLineSuperseded>()?;
    module.add_class::<operations::send_in::SendInLineNotYetAdvanced>()?;
    module.add_class::<operations::send_in::SendInLineMigrationFailed>()?;
    module.add_class::<operations::rerun_in::RerunInLineMigrationFailed>()?;
    module.add_class::<operations::send_in::SendInOtherInstallation>()?;
    module.add_class::<operations::send_in::SendInSchemaMissing>()?;
    module.add_class::<operations::send_in::SendInLineNotRead>()?;
    module.add_class::<operations::send_in::SendInStatementFailed>()?;
    module.add_class::<operations::send_in::SendInRowRefused>()?;
    module.add_class::<operations::send_in::CommandEnqueuedRecord>()?;
    module.add_class::<operations::send_in::CommandKeyReplayedRecord>()?;
    module.add_class::<operations::send_in::CommandKeyConflictRecord>()?;
    module.add_class::<operations::send_in::CommandClassNotRegisteredRecord>()?;
    module.add_class::<operations::send_in::CommandPendingRecord>()?;
    module.add_class::<operations::send_in::CommandNotRecordedRecord>()?;
    module.add_class::<operations::send_in::CommandReadHandleFailedRecord>()?;
    module.add_class::<operations::send_in::CommandReadFailedRecord>()?;
    module.add_class::<operations::send_in::CommandAnswerUnreadableRecord>()?;
    module.add_class::<operations::send_in::CommandIdRefused>()?;
    module.add_class::<operations::send_in::AppDatabasesAccepted>()?;
    module.add_class::<operations::send_in::AppDatabasesRefusedRecord>()?;
    module.add_class::<operations::enqueue::SentKey>()?;
    module.add_class::<operations::enqueue::EnqueueRequest>()?;
    module.add_class::<operations::enqueue::Enqueued>()?;
    module.add_class::<operations::expiry_and_orphans::PendingExpiryDrained>()?;
    module.add_class::<operations::expiry_and_orphans::PendingExpiryBoundReached>()?;
    module.add_class::<operations::expiry_and_orphans::PendingExpiryFailed>()?;
    module.add_class::<operations::expiry_and_orphans::OrphanPageAudited>()?;
    module.add_class::<operations::expiry_and_orphans::OrphanAuditLockBusy>()?;
    module.add_class::<operations::expiry_and_orphans::OrphanAuditFailed>()?;
    module.add_class::<operations::expiry_and_orphans::TaskRowEnded>()?;
    module.add_class::<operations::failed_attempt::NoRetry>()?;
    module.add_class::<operations::failed_attempt::RetryAfter>()?;
    module.add_class::<operations::failed_attempt::FinishFailedAttemptRequest>()?;
    module.add_class::<operations::failed_attempt::RetryNotRequested>()?;
    module.add_class::<operations::failed_attempt::RetryPastDeadline>()?;
    module.add_class::<operations::failed_attempt::CapacityWoken>()?;
    module.add_class::<operations::failed_attempt::AttemptFailureApplied>()?;
    module.add_class::<operations::failed_attempt::AttemptRetryScheduled>()?;
    module.add_class::<operations::failed_attempt::AttemptClaimReleased>()?;
    module.add_class::<operations::queue_starts::QueueStartsRequest>()?;
    module.add_class::<operations::queue_starts::QueueStartsRecord>()?;
    module.add_class::<operations::queue_starts::QueueStartsFailed>()?;
    module.add_class::<operations::release::ReleaseClaimsRequest>()?;
    module.add_class::<operations::release::ClaimsReleased>()?;
    module.add_class::<operations::release::ReleasedRow>()?;
    module.add_class::<operations::release::NotHeldRow>()?;
    module.add_class::<operations::release::ReleaseFailed>()?;
    module.add_class::<operations::result::RawResultRecordRecord>()?;
    module.add_class::<operations::result::RawResultAbsent>()?;
    module.add_class::<operations::start::AttemptStarted>()?;
    module.add_class::<operations::start::RunWorkflowNode>()?;
    module.add_class::<operations::start::AttemptMissed>()?;
    module.add_class::<operations::start::DeadlineBeforeStart>()?;
    module.add_class::<operations::start::StartFailed>()?;
    module.add_class::<operations::finalizing::FinalizingMarked>()?;
    module.add_class::<operations::finalizing::FinalizingNotHeld>()?;
    module.add_class::<operations::finalizing::MarkFinalizingFailed>()?;
    module.add_class::<operations::stop_before_start::StoppedBeforeStart>()?;
    module.add_class::<operations::stop_before_start::ResumedBeforeStart>()?;
    module.add_class::<operations::stop_before_start::StopBeforeStartFailed>()?;
    module.add_class::<operations::schema::SchemaInstalledRecord>()?;
    module.add_class::<operations::schema::SchemaInstallNotRunRecord>()?;
    module.add_class::<operations::schema::SchemaStatusRecord>()?;
    module.add_class::<operations::stale_claims::StaleClaimsDrained>()?;
    module.add_class::<operations::stale_claims::StaleClaimsBoundReached>()?;
    module.add_class::<operations::stale_claims::StaleClaimsRequeueFailed>()?;
    module.add_class::<operations::stale_running::StaleRunningRecovered>()?;
    module.add_class::<operations::stale_running::StaleRunningScanFull>()?;
    module.add_class::<operations::stale_running::StaleRunningScanFailed>()?;
    module.add_class::<operations::success::SuccessBatchRequest>()?;
    module.add_class::<operations::success::SuccessApplied>()?;
    module.add_class::<operations::success::SuccessesWritten>()?;
    module.add_class::<operations::success::BatchNotSent>()?;
    module.add_class::<operations::success::BatchRefused>()?;
    module.add_class::<operations::success::BatchCommitUnknown>()?;
    module.add_class::<operations::success::WorkflowSuccessApplied>()?;
    module.add_class::<operations::task_info::TaskInfoRecord>()?;
    module.add_class::<operations::task_info::TaskInfoResultNotRequested>()?;
    module.add_class::<operations::task_info::TaskInfoResultNotStored>()?;
    module.add_class::<operations::task_info::TaskInfoResultStored>()?;
    module.add_class::<operations::task_info::TaskAttemptRecord>()?;
    module.add_class::<operations::task_info::TaskInfoNotFound>()?;
    module.add_class::<operations::task_workflow_node::TaskWorkflowNodeLinked>()?;
    module.add_class::<operations::task_workflow_node::TaskWorkflowNodeNotLinked>()?;
    module.add_class::<operations::monitoring_reads::TaskListQuery>()?;
    module.add_class::<operations::monitoring_reads::TaskFacetsQuery>()?;
    module.add_class::<operations::monitoring_reads::TaskStatusCountsQuery>()?;
    module.add_class::<operations::monitoring_reads::TaskBreakdownQuery>()?;
    module.add_class::<operations::monitoring_reads::WorkflowRunsQuery>()?;
    module.add_class::<operations::monitoring_reads::MonitoringJson>()?;
    module.add_class::<operations::monitoring_reads::TaskDetailAbsent>()?;
    module.add_class::<operations::task_lists::StaleTaskRecord>()?;
    module.add_class::<operations::task_lists::ExpiredTaskRecord>()?;
    module.add_class::<operations::task_lists::StaleTaskListComplete>()?;
    module.add_class::<operations::task_lists::StaleTaskListTruncated>()?;
    module.add_class::<operations::task_lists::ExpiredTaskListComplete>()?;
    module.add_class::<operations::task_lists::ExpiredTaskListTruncated>()?;
    module.add_class::<operations::worker_ping::WorkerPongRecord>()?;
    module.add_class::<operations::worker_ping::WorkerPongsRecord>()?;
    module.add_class::<operations::worker_reads::ResourceShortageRecord>()?;
    module.add_class::<operations::worker_reads::DownSlotRecord>()?;
    module.add_class::<operations::worker_reads::AllSlotsServingRecord>()?;
    module.add_class::<operations::worker_reads::SlotsDownRecord>()?;
    module.add_class::<operations::worker_reads::ExecutionClassBudgetRecord>()?;
    module.add_class::<operations::worker_reads::ProfileNamedRecord>()?;
    module.add_class::<operations::worker_reads::ProfileNotRecordedRecord>()?;
    module.add_class::<operations::worker_reads::WorkerStateRecord>()?;
    module.add_class::<operations::worker_reads::WorkerStatesRecord>()?;
    module.add_class::<operations::worker_reads::WorkerStateAbsent>()?;
    module.add_class::<operations::worker_reads::StreamServedRecord>()?;
    module.add_class::<operations::worker_reads::StreamWithoutCapacityRecord>()?;
    module.add_class::<operations::worker_reads::StreamUnservedRecord>()?;
    module.add_class::<operations::worker_reads::StreamCoverageRecord>()?;
    module.add_class::<operations::worker_reads::ExecutionClassCoverageRecord>()?;
    module.add_class::<operations::worker_reads::OldestWaitingRecord>()?;
    module.add_class::<operations::worker_reads::NoneDueRecord>()?;
    module.add_class::<operations::worker_reads::PendingStreamRecord>()?;
    module.add_class::<operations::worker_reads::BudgetLoadRecord>()?;
    module.add_class::<operations::worker_reads::WorkerExecutionClassLoadRecord>()?;
    module.add_class::<operations::worker_reads::ExecutionClassReportRecord>()?;
    module.add_class::<operations::monitoring_window::MonitoringWindowRecord>()?;
    module.add_class::<operations::monitoring_window::WindowRefusedRecord>()?;
    module.add_class::<operations::workflow_lifecycle::WorkflowPaused>()?;
    module.add_class::<operations::workflow_lifecycle::WorkflowNotRunning>()?;
    module.add_class::<operations::workflow_lifecycle::WorkflowCancelled>()?;
    module.add_class::<operations::workflow_lifecycle::WorkflowNotCancellable>()?;
    module.add_class::<operations::workflow_lifecycle::WorkflowAbsent>()?;
    module.add_class::<operations::workflow_reads::WorkflowStatusRead>()?;
    module.add_class::<operations::workflow_reads::WorkflowCompletedRead>()?;
    module.add_class::<operations::workflow_reads::WorkflowEndedRead>()?;
    module.add_class::<operations::workflow_reads::WorkflowPausedRead>()?;
    module.add_class::<operations::workflow_reads::WaitTimedOut>()?;
    module.add_class::<operations::workflow_reads::StoredNodeResultRecord>()?;
    module.add_class::<operations::workflow_reads::WorkflowNodeResultsRead>()?;
    module.add_class::<operations::workflow_reads::NodeResultNotStored>()?;
    module.add_class::<operations::workflow_reads::NodeAbsent>()?;
    module.add_class::<operations::workflow_reads::StoredNodeRecord>()?;
    module.add_class::<operations::workflow_reads::WorkflowNodesRead>()?;
    module.add_class::<operations::workflow_retention::WorkflowsDeleted>()?;
    module.add_class::<operations::workflow_retention::WorkflowDeleteFailed>()?;
    module.add_class::<operations::paused_expiry::PausedExpired>()?;
    module.add_class::<operations::paused_expiry::PausedExpiryFailed>()?;
    module.add_class::<scheduler::SchedulerStarted>()?;
    module.add_class::<scheduler::SchedulerStartRefused>()?;
    module.add_class::<scheduler::SchedulerStartFailed>()?;
    module.add_class::<scheduler::SchedulerTicked>()?;
    module.add_class::<scheduler::SchedulerTickFailed>()?;
    module.add_class::<scheduler::SchedulerStopped>()?;
    module.add_class::<web_handler::MonitoringHandler>()?;
    module.add_class::<web_handler::RouteAccess>()?;
    module.add_class::<web_handler::AccessGrant>()?;
    module.add_class::<web_handler::MonitoringRequest>()?;
    module.add_class::<web_handler::MonitoringResponse>()?;
    module.add_class::<web_handler::EventStream>()?;
    module.add_class::<web_handler::EventFrame>()?;
    module.add_class::<web_handler::EventStreamEnded>()?;
    module.add_class::<web_handler::EventStreamRefused>()?;
    module.add_class::<worker::PreparedWorker>()?;
    module.add_class::<worker::WorkerProfileRefused>()?;
    module.add_class::<worker::WorkerStopped>()?;
    module.add_class::<worker::WorkerBootFailed>()?;
    module.add_class::<worker::WorkerFailed>()?;
    module.add_class::<worker::WorkerSuperseded>()?;
    module.add_class::<worker::StopRequested>()?;
    module.add_class::<fleet_metrics::ListenAddress>()?;
    module.add_class::<fleet_metrics::ListenAddressRefused>()?;
    module.add_class::<fleet_metrics::FleetMetricsServer>()?;
    module.add_class::<fleet_metrics::FleetMetricsStopped>()?;
    module.add_class::<fleet_metrics::FleetMetricsFailed>()?;
    module.add_function(wrap_pyfunction!(baseline_sql_files, module)?)?;
    module.add_function(wrap_pyfunction!(migration_sql_files, module)?)?;
    module.add_function(wrap_pyfunction!(core_state, module)?)?;
    module.add_function(wrap_pyfunction!(mint_task_id, module)?)?;
    module.add_function(wrap_pyfunction!(
        operations::rerun_in::decide_rerun_in_function,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        operations::rerun_in::decode_rerun_in_function,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        operations::send_in::decode_send_in_function,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        operations::send_in::parse_command_id_function,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        operations::send_in::check_app_databases_function,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(worker::prepare_worker, module)?)?;
    module.add_function(wrap_pyfunction!(
        fleet_metrics::parse_listen_address,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        fleet_metrics::prepare_fleet_metrics,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(refresh_log_levels, module)?)?;
    module.add_function(wrap_pyfunction!(
        operations::monitoring_window::resolve_monitoring_window,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(set_panic_rule, module)?)?;
    module.add_function(wrap_pyfunction!(trace_link_refusal, module)?)?;
    module.add_function(wrap_pyfunction!(crash_rule_of_stored_options, module)?)?;
    module.add_function(wrap_pyfunction!(key_horizon_refusal, module)?)?;
    module.add_function(wrap_pyfunction!(key_horizon_text, module)?)?;
    module.add_class::<EndsFailed>()?;
    module.add_class::<RetriedUpTo>()?;
    module.add_class::<AttemptCount>()?;
    frames::add_frames(module)?;
    encode::add_encode(module)?;
    errors::add_errors(module)?;
    core_failures::add_failure_classes(module)?;
    Ok(())
}
