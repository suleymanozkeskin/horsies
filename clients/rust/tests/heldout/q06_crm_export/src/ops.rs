use horsies::{
    CancelScope, Client, CommandApplied, CommandOutcome, PageRequest, Reason, RunEndKind,
    RunFilter, RunSummary, Task, TaskCancelReason, TaskRunId, TaskRunOpenCode, TaskRunQueue,
    TaskRunStateCode, TaskRunStatus,
};

use super::domain::{
    ActiveExportItem, ExportLifecycle, ExportOpsError, ExportStatusView, StopExportResult,
};
use super::tasks::ExportCrmData;

fn to_ops_error(reason: &impl Reason) -> ExportOpsError {
    ExportOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().map(str::to_owned),
    }
}

fn lifecycle_from_end(end: RunEndKind) -> ExportLifecycle {
    match end {
        RunEndKind::Completed => ExportLifecycle::Completed,
        RunEndKind::Failed => ExportLifecycle::Failed,
        RunEndKind::Cancelled => ExportLifecycle::Stopped,
        RunEndKind::DeadlinePassed => ExportLifecycle::Expired,
    }
}

fn lifecycle_from_task_state(state: &TaskRunStatus) -> ExportLifecycle {
    match state {
        TaskRunStatus::Open(open) => match open.code {
            TaskRunOpenCode::Waiting | TaskRunOpenCode::WaitsForWorkflowRun => {
                ExportLifecycle::Waiting
            }
            TaskRunOpenCode::Claimed | TaskRunOpenCode::Running => ExportLifecycle::Running,
            TaskRunOpenCode::Cancelling => ExportLifecycle::StoppingInProgress,
        },
        TaskRunStatus::Ended(ended) => lifecycle_from_end(ended.end),
    }
}

fn queue_name(queue: TaskRunQueue) -> Option<String> {
    match queue {
        TaskRunQueue::OnQueue(on_queue) => Some(on_queue.name),
        TaskRunQueue::InlineStepRun | TaskRunQueue::DatabaseStepRun => None,
    }
}

async fn collect_filtered_exports(
    app: &Client,
    filter: RunFilter,
    out: &mut Vec<ActiveExportItem>,
) -> Result<(), ExportOpsError> {
    let mut page_request = PageRequest::first(200);
    loop {
        let page = app
            .ops()
            .list_runs(filter.clone(), page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;

        for summary in page.items {
            let row = match summary {
                RunSummary::Task(row) => row,
                RunSummary::Workflow(_) => continue,
            };
            out.push(ActiveExportItem {
                run_id_text: row.run.to_string(),
                lifecycle: lifecycle_from_task_state(&row.state),
                sent_at: row.sent_at,
            });
        }

        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, 200),
            None => break,
        }
    }
    Ok(())
}

/// Lists the running exports and the exports whose stop was asked for and has not completed yet.
pub async fn list_active_exports(app: &Client) -> Result<Vec<ActiveExportItem>, ExportOpsError> {
    let mut items = Vec::new();
    let live = RunFilter::open_task_runs().states(&[horsies::TaskRunOpenCode::Claimed, horsies::TaskRunOpenCode::Running, horsies::TaskRunOpenCode::Cancelling]).definition(ExportCrmData::definition());
    collect_filtered_exports(app, live, &mut items).await?;
    let cancelling = RunFilter::task_runs()
        .definition(ExportCrmData::definition())
        .task_state(TaskRunStateCode::Cancelling);
    collect_filtered_exports(app, cancelling, &mut items).await?;
    Ok(items)
}

/// Stops an export by run id. Safe to call twice: a cancel in progress stays as it is, and an export that finished in
/// the same second reports its one end. A cancel is a command, so a cancel whose reply was lost is made again once.
pub async fn stop_export(
    app: &Client,
    run_id_text: &str,
    reason: &str,
) -> Result<StopExportResult, ExportOpsError> {
    let id: TaskRunId = run_id_text
        .parse()
        .map_err(|invalid| to_ops_error(&invalid))?;
    let run_ref = ExportCrmData::ref_of(id);

    let first = app
        .cancel(&run_ref, CancelScope::StopIfRunning, reason)
        .await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => {
            app.cancel(&run_ref, CancelScope::StopIfRunning, reason)
                .await
        }
        other => other,
    };
    match outcome {
        CommandOutcome::Applied { applied_at } => Ok(StopExportResult::StopRecorded {
            applied: CommandApplied::Applied { applied_at },
        }),
        CommandOutcome::AlreadyInTargetState => Ok(StopExportResult::StopRecorded {
            applied: CommandApplied::AlreadyInTargetState,
        }),
        CommandOutcome::NotApplied(TaskCancelReason::RunAlreadyEnded(ended)) => {
            Ok(StopExportResult::AlreadyFinished {
                final_status: lifecycle_from_end(ended.end),
                ended_at: ended.ended_at,
            })
        }
        CommandOutcome::NotApplied(other) => Err(to_ops_error(&other)),
        CommandOutcome::MaybeApplied(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Reads the current export status. A cancelling export reports `StoppingInProgress`, never `Stopped`, until its
/// attempt ends and the run ends cancelled.
pub async fn read_export_status(
    app: &Client,
    run_id_text: &str,
) -> Result<ExportStatusView, ExportOpsError> {
    let id: TaskRunId = run_id_text
        .parse()
        .map_err(|invalid| to_ops_error(&invalid))?;
    let run_ref = ExportCrmData::ref_of(id);
    let state = app
        .state(&run_ref)
        .await
        .map_err(|reason| to_ops_error(&reason))?;
    Ok(ExportStatusView {
        run_id_text: run_id_text.to_string(),
        lifecycle: lifecycle_from_task_state(&state.state),
        queue: queue_name(state.queue),
        sent_at: state.sent_at,
    })
}
