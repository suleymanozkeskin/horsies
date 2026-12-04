//! Monitoring reads and actions over the app, on the core's monitoring
//! queries (Python `horsies.monitoring`).
//!
//! Each function takes the app in place of a broker: it connects the app's
//! handle (in a worker child, the child's producer handle) and runs the
//! core's function of the same name. No function installs the schema, as
//! Python's monitoring reads do not.
//!
//! - A read returns [`MonitoringResult`]. A connect that fails is
//!   `DATABASE_OPERATION_FAILED` with the read's name and the cause, and with the
//!   retry rule of the cause; no statement ran.
//! - The task detail answers [`TaskDetailRead::Found`], or
//!   [`TaskDetailRead::NotFound`] with its [`TaskAbsenceReason`]. A run or a
//!   node that no row holds is `Ok(None)`.
//! - The list and aggregate reads take a query built on a [`MonitoringWindow`],
//!   which only [`resolve_monitoring_window`] builds.
//! - [`cancel_task`] writes; the `*_action` functions write and answer as
//!   the monitoring web routes do ([`ActionOutcome`]).
//! - In a process that was forked without `exec` after the core's process
//!   runtime started, every function panics before it connects: a fork is a
//!   state of the process, never a result.

use std::future::Future;
use std::sync::Arc;

use horsies_core::monitoring as core_monitoring;
use horsies_core::{BrokerError, ChildSpecSource, PostgresBroker};
use uuid::Uuid;

use crate::process_state::refuse_in_a_fork;
use crate::Horsies;

pub use horsies_core::monitoring::resolve_monitoring_window;
pub use horsies_core::monitoring::{
    categorize_error_code, duration, elapsed, task_action_outcome, ActionBody, ActionConflictCode,
    ActionOutcome, ActionResponse, Breakdown, BreakdownCounts, BreakdownGroup, BudgetLoad,
    CancelPolicy, CancelTaskBody, DatabaseLiveness, DownSlot, DownSlots, ErrorCategory, ErrorFacet,
    ExecutionClassReport, FacetValue, Facets, GroupRow, HistoryContractSource, LivenessReport,
    MonitoringQueryError, MonitoringQueryErrorCode, MonitoringQueryErrorSource, MonitoringResult,
    MonitoringWindow, PageRefused, PendingStream, ScheduleStateInfo, SlotHealth, SnapshotProfile,
    SortDirection, StatusCount, StreamCoverageState, StreamWait, TaskAbsenceReason,
    TaskActionError, TaskActionErrorCode, TaskActionResult, TaskAttemptDetail, TaskBreakdownQuery,
    TaskCancelled, TaskDetail, TaskDetailNotFound, TaskDetailRead, TaskFacetsQuery, TaskFilters,
    TaskGroupBy, TaskListPage, TaskListQuery, TaskRowInfo, TaskSortField, TaskStatusCountsQuery,
    TaskSummary, WindowRefused, WorkerExecutionClassLoad, WorkerHistoryPoint, WorkerPong,
    WorkerStateInfo, WorkflowEdge, WorkflowNodeDetail, WorkflowNodeSummary, WorkflowRunDetail,
    WorkflowRunSummary, WorkflowRunsQuery, INTERNAL_SERVER_ERROR_TEXT, LIST_ROW_BOUND,
    MAX_BREAKDOWN_LIMIT, MAX_TASK_PAGE_LIMIT, MAX_TASK_PAGE_REACH, MAX_WORKFLOW_RUNS_LIMIT,
    MONITORING_WINDOW_DEFAULT, MONITORING_WINDOW_MAX, RESUME_RECOVERY_WARNING, STATE_CONFLICT,
};
pub use horsies_core::monitoring::{
    AttemptClaimsInfo, AttemptFinalizingInfo, AttemptPhasesInfo, AttemptPlacementInfo,
    AttemptRecordedByInfo, MissingRecord, NodeEndpointInfo, NodeTimingInfo, PauseEndInfo,
    PauseIntervalInfo, RunConflictInfo, RunCoverageInfo, RunTimingInfo, SegmentClaimInfo,
    SegmentEndInfo, SegmentPhaseInfo, SegmentSourceInfo, TerminalNodeStatus, TimingBoundary,
    TimingConflictInfo, TimingSegmentInfo, UnavailableReason, UnknownReason, WorkflowEventKind,
};

/// The count of each task status over the live table and the history
/// window, all seven statuses in their fixed order.
///
/// Errors: `DATABASE_OPERATION_FAILED`; `HISTORY_CONTRACT_VIOLATION` for a history
/// row whose status is not a task status.
pub async fn task_status_counts(
    app: &Horsies,
    query: &TaskStatusCountsQuery,
) -> MonitoringResult<Vec<StatusCount>> {
    let broker = monitoring_broker(app, "task status counts query").await?;
    core_monitoring::task_status_counts(&broker, query).await
}

/// The distinct workers, task names, queues and error codes with counts.
///
/// Errors: as [`task_status_counts`].
pub async fn task_facets(app: &Horsies, query: &TaskFacetsQuery) -> MonitoringResult<Facets> {
    let broker = monitoring_broker(app, "task facets query").await?;
    core_monitoring::task_facets(&broker, query).await
}

/// The task counts per worker, task name or queue, highest total first.
///
/// Errors: as [`task_status_counts`].
pub async fn task_breakdown(
    app: &Horsies,
    query: &TaskBreakdownQuery,
) -> MonitoringResult<Breakdown> {
    let broker = monitoring_broker(app, "task breakdown query").await?;
    core_monitoring::task_breakdown(&broker, query).await
}

/// One page of the task list over the live table and the history window,
/// with its total.
///
/// Errors: as [`task_status_counts`].
pub async fn list_tasks(app: &Horsies, query: &TaskListQuery) -> MonitoringResult<TaskListPage> {
    let broker = monitoring_broker(app, "task list query").await?;
    core_monitoring::list_tasks(&broker, query).await
}

/// The task `task_id`: found in the live table or in the history, or not
/// found with its absence reason.
///
/// Errors: `HISTORY_CONTRACT_VIOLATION` for a history row that does not
/// decode; `DATABASE_OPERATION_FAILED` otherwise.
pub async fn get_task_detail(app: &Horsies, task_id: Uuid) -> MonitoringResult<TaskDetailRead> {
    let broker = monitoring_broker(app, "task detail query").await?;
    core_monitoring::get_task_detail(&broker, task_id).await
}

/// The distinct names of the root runs, at most [`LIST_ROW_BOUND`].
///
/// Errors: `DATABASE_OPERATION_FAILED`.
pub async fn list_workflow_names(app: &Horsies) -> MonitoringResult<Vec<String>> {
    let broker = monitoring_broker(app, "workflow names query").await?;
    core_monitoring::list_workflow_names(&broker).await
}

/// The newest root runs, filtered by workflow name and status.
///
/// Errors: `DATABASE_OPERATION_FAILED`.
pub async fn list_workflow_runs(
    app: &Horsies,
    query: &WorkflowRunsQuery,
) -> MonitoringResult<Vec<WorkflowRunSummary>> {
    let broker = monitoring_broker(app, "workflow runs query").await?;
    core_monitoring::list_workflow_runs(&broker, query).await
}

/// The run `workflow_id` with its nodes, edges and phase timing
/// ([`RunTimingInfo`] on the run, [`NodeTimingInfo`] on each node), or
/// `None` when no run has the id. One statement reads the run.
///
/// Errors: `DATABASE_OPERATION_FAILED`; `HISTORY_CONTRACT_VIOLATION` for an
/// attempt archive that does not decode.
pub async fn get_workflow_run(
    app: &Horsies,
    workflow_id: Uuid,
) -> MonitoringResult<Option<WorkflowRunDetail>> {
    let broker = monitoring_broker(app, "workflow run detail query").await?;
    core_monitoring::get_workflow_run(&broker, workflow_id).await
}

/// The node `node_index` of the run `workflow_id`, with its task and the
/// task's attempts, or `None` when the run has no such node.
///
/// Errors: as [`get_task_detail`].
pub async fn get_workflow_node(
    app: &Horsies,
    workflow_id: Uuid,
    node_index: i32,
) -> MonitoringResult<Option<WorkflowNodeDetail>> {
    let broker = monitoring_broker(app, "workflow node detail query").await?;
    core_monitoring::get_workflow_node(&broker, workflow_id, node_index).await
}

/// Every schedule state, soonest next run first, at most
/// [`LIST_ROW_BOUND`].
///
/// Errors: `DATABASE_OPERATION_FAILED`.
pub async fn list_schedules(app: &Horsies) -> MonitoringResult<Vec<ScheduleStateInfo>> {
    let broker = monitoring_broker(app, "schedule state query").await?;
    core_monitoring::list_schedules(&broker).await
}

/// Move a live task that is not a workflow task to CANCELLED (Python
/// `horsies.monitoring.cancel_task`). PENDING and CLAIMED are eligible;
/// RUNNING only with [`CancelPolicy::IncludeRunning`]. Writes.
///
/// A RUNNING task moves at once, and the same statement records its running
/// attempt with the outcome `CANCELLED`. The worker that runs it gets the
/// cancel notice and gives the cancel to the task code:
/// `TaskRuntime::cancelled()` completes, `TaskRuntime::is_cancelled()` is
/// `true`, and `TaskRuntime::cancel_state()` is `Requested` with the cause
/// `Operator`. Code that does not stop runs on until it returns; what it
/// returns is dropped. An `ISOLATED` task with `cancel_grace_ms` is killed
/// with its child that long after the cancel reached it.
///
/// Errors: `TASK_NOT_FOUND`, `TASK_IS_WORKFLOW_TASK`,
/// `TASK_NOT_CANCELLABLE` (with the current status), `STORED_DATA_INVALID`,
/// `DATABASE_OPERATION_FAILED` (nothing changed; also for a failed connect),
/// and `OUTCOME_UNKNOWN` (the statement was sent and its reply was lost: the
/// cancel may have committed).
pub async fn cancel_task(
    app: &Horsies,
    task_id: Uuid,
    policy: CancelPolicy,
) -> TaskActionResult<TaskCancelled> {
    refuse_in_a_fork(format_args!("Task cancel of task {task_id}"));
    match app.reads_handle().broker().await {
        Ok(broker) => core_monitoring::cancel_task(&broker, task_id, policy).await,
        Err(error) => Err(TaskActionError::cancel_failed(task_id, error)),
    }
}

/// [`cancel_task`], answered as the web route `POST /api/tasks/{id}/cancel`
/// answers it. Writes.
pub async fn cancel_task_action(
    app: &Horsies,
    task_id: Uuid,
    policy: CancelPolicy,
) -> ActionOutcome {
    task_action_outcome(cancel_task(app, task_id, policy).await)
}

/// Pause the workflow `workflow_id`, answered as the web route
/// `POST /api/workflows/{id}/pause` answers it: 200, 404, 409 with the
/// current status, or a database failure (a failed connect too): 503 when
/// the cause may clear, 500 when it stays. Writes.
pub async fn pause_workflow_action(app: &Horsies, workflow_id: Uuid) -> ActionOutcome {
    action(app, "Workflow pause", |broker| async move {
        core_monitoring::pause_workflow_action(&broker, workflow_id).await
    })
    .await
}

/// Resume the workflow `workflow_id`, answered as the web route
/// `POST /api/workflows/{id}/resume` answers it. The sub-workflow children
/// that the resume owes build from the workflow definitions registered on
/// `app`. Writes.
pub async fn resume_workflow_action(app: &Horsies, workflow_id: Uuid) -> ActionOutcome {
    let children = resume_children(app);
    action(app, "Workflow resume", |broker| async move {
        core_monitoring::resume_workflow_action(&broker, workflow_id, children.as_ref()).await
    })
    .await
}

/// Cancel the workflow `workflow_id`, answered as the web route
/// `POST /api/workflows/{id}/cancel` answers it. Writes.
pub async fn cancel_workflow_action(app: &Horsies, workflow_id: Uuid) -> ActionOutcome {
    action(app, "Workflow cancel", |broker| async move {
        core_monitoring::cancel_workflow_action(&broker, workflow_id).await
    })
    .await
}

/// Where a resume of `app` builds each owed sub-workflow child: the
/// workflow registry of `app`, with the definitions registered when the
/// child builds.
pub(crate) fn resume_children(app: &Horsies) -> Arc<dyn ChildSpecSource> {
    Arc::clone(app.workflows()) as Arc<dyn ChildSpecSource>
}

/// The connected broker of `app`'s read handle, for the monitoring read
/// `operation`. Installs no schema.
///
/// Errors: `DATABASE_OPERATION_FAILED` with the retry rule of the failed connect.
///
/// # Panics
///
/// In a fork, without `exec`, of the process that started the core's
/// process runtime. Nothing ran.
async fn monitoring_broker(
    app: &Horsies,
    operation: &str,
) -> MonitoringResult<Arc<PostgresBroker>> {
    refuse_in_a_fork(format_args!("the monitoring {operation}"));
    app.reads_handle()
        .broker()
        .await
        .map_err(|error| connect_failed(operation, error))
}

/// The error of a failed connect before the read `operation`. Pure.
fn connect_failed(operation: &str, error: BrokerError) -> MonitoringQueryError {
    MonitoringQueryError::connect_failed(operation, error)
}

/// Run the workflow action `run` on `app`'s broker; a failed connect is
/// answered with the cause (`<subject> failed: <cause>`), 503 when the cause
/// may clear and 500 when it stays
/// ([`core_monitoring::connect_failed_action`]).
///
/// # Panics
///
/// In a fork, without `exec`, of the process that started the core's
/// process runtime. Nothing ran.
async fn action<F, Fut>(app: &Horsies, subject: &str, run: F) -> ActionOutcome
where
    F: FnOnce(Arc<PostgresBroker>) -> Fut,
    Fut: Future<Output = ActionOutcome>,
{
    refuse_in_a_fork(format_args!("{subject}"));
    match app.reads_handle().broker().await {
        Ok(broker) => run(broker).await,
        Err(error) => core_monitoring::connect_failed_action(subject, &error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppConfig;

    /// An app with no task and no workflow. Building it does no I/O.
    fn app() -> Horsies {
        Horsies::new(AppConfig::from_database_url(
            "postgresql://localhost/horsies",
            crate::OutageTolerance::none(),
            crate::TEST_KEY_HORIZON,
        ))
        .unwrap()
    }

    #[test]
    fn a_failed_connect_is_db_operation_failed_with_the_read_and_the_retry_rule() {
        let error = connect_failed("task list query", BrokerError::ListenerClosed);
        assert_eq!(
            error.code(),
            MonitoringQueryErrorCode::DatabaseOperationFailed
        );
        assert!(error.message().starts_with("task list query failed: "));
        assert_eq!(
            error.retryable(),
            BrokerError::ListenerClosed.is_retryable()
        );
        assert!(matches!(
            error,
            MonitoringQueryError::DatabaseOperationFailed {
                cause: MonitoringQueryErrorSource::Broker(BrokerError::ListenerClosed),
                ..
            }
        ));
    }

    /// A resume builds each owed child through the app's registry: a
    /// definition key that the app has not registered fails the node with
    /// `CHILD_GRAPH_LOAD_FAILED`.
    #[tokio::test]
    async fn a_resume_builds_children_from_the_app_s_definitions() {
        let app = app();
        let source = resume_children(&app);
        let request = horsies_core::ChildSpecRequest {
            parent_workflow_id: Uuid::nil(),
            parent_workflow_name: "parent".to_owned(),
            task_index: 0,
            child_depth: 1,
            definition_key: Some("tests.absent.v1".to_owned()),
            params: horsies_core::SubWorkflowParameters::NotGiven,
            node_input: "{}".to_owned(),
            args_from: None,
            sources: Vec::new(),
        };
        match source.child_spec(request).await {
            Ok(horsies_core::ClientChildSpec::NodeFails { failure_result, .. }) => {
                assert!(
                    failure_result.contains("CHILD_GRAPH_LOAD_FAILED"),
                    "{failure_result}"
                );
            }
            other => panic!("expected the node to fail its load, got {other:?}"),
        }
    }
}
