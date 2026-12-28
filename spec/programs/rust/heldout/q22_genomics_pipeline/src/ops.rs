use std::time::Duration;

use perennial::{
    Client, CommandOutcome, Graph, GraphRunRef, KeyedStartOutcome, LimitKey, LimitRole, Once,
    PageRequest, Quarantine, QuarantineReason, Reason, RunEndKind, RunFilter, RunSummary,
    RunningSteps, TaskRunState, WorkflowRunId, WorkflowRunOpenCode, WorkflowRunQuarantinedCode,
    WorkflowRunState, sets::WorkflowCommandReason,
};

use crate::domain::{
    CohortInput, CohortSummaryOutput, CohortTreeInspection, GenomicsOpsError, QuarantinedChildInfo,
    RootStop, SampleSpec, StartedCohortRun, TreeStopReport, cohort_start_key,
    validate_cohort_input,
};
use crate::graphs::{GenomicsPipeline, SAMPLE_CONCURRENCY_LIMIT_NAME};

const PAGE_SIZE: u32 = 500;
/// How long the cohort key stays after its run ends: a start within this window returns the same run.
const COHORT_KEY_KEPT: Duration = Duration::from_secs(7 * 86_400);

fn to_ops_error(reason: &impl Reason) -> GenomicsOpsError {
    GenomicsOpsError::Refused {
        code: reason.code().to_string(),
        retry_guidance: reason.retry().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

fn workflow_state_label(state: &WorkflowRunState) -> &'static str {
    match state {
        WorkflowRunState::Open(open) => match open.code {
            WorkflowRunOpenCode::Active => "active",
            WorkflowRunOpenCode::Ending => "ending",
        },
        WorkflowRunState::Paused(_) => "paused",
        WorkflowRunState::Quarantined(quarantined) => match quarantined.code {
            WorkflowRunQuarantinedCode::Quarantined => "quarantined",
            WorkflowRunQuarantinedCode::QuarantinedWhileEnding => "quarantined_while_ending",
        },
        WorkflowRunState::QuarantinedWhilePaused(_) => "quarantined_while_paused",
        WorkflowRunState::Ended(_) => "ended",
    }
}

/// The end of a listed run, or `None` while the run is open.
fn end_of_summary(summary: &RunSummary) -> Option<RunEndKind> {
    match summary {
        RunSummary::Task(row) => match &row.state {
            TaskRunState::Open(_) => None,
            TaskRunState::Ended(ended) => Some(ended.end),
        },
        RunSummary::Workflow(row) => match &row.state {
            WorkflowRunState::Ended(ended) => Some(ended.end),
            WorkflowRunState::Open(_)
            | WorkflowRunState::Paused(_)
            | WorkflowRunState::Quarantined(_)
            | WorkflowRunState::QuarantinedWhilePaused(_) => None,
        },
    }
}

fn quarantine_reason_label(reason: QuarantineReason) -> &'static str {
    match reason {
        QuarantineReason::WorkflowCodeRaised => "WORKFLOW_CODE_RAISED",
        QuarantineReason::JournalMismatch => "JOURNAL_MISMATCH",
        QuarantineReason::StepInputChanged => "STEP_INPUT_CHANGED",
        QuarantineReason::WakeUpCrashLimitReached => "WAKE_UP_CRASH_LIMIT_REACHED",
        QuarantineReason::StepNotInDefinitions => "STEP_NOT_IN_DEFINITIONS",
        QuarantineReason::SentRunNotInDefinitions => "SENT_RUN_NOT_IN_DEFINITIONS",
        QuarantineReason::ObservedRunNotInDefinitions => "OBSERVED_RUN_NOT_IN_DEFINITIONS",
        QuarantineReason::SegmentFull => "SEGMENT_FULL",
        QuarantineReason::RecordUnreadable => "RECORD_UNREADABLE",
        QuarantineReason::GraphBuildRefused => "GRAPH_BUILD_REFUSED",
        QuarantineReason::WakeUpEndNotRecorded => "WAKE_UP_END_NOT_RECORDED",
        QuarantineReason::EndHookTargetNotInDefinitions => "END_HOOK_TARGET_NOT_IN_DEFINITIONS",
        QuarantineReason::NewSegmentVersionNotRegistered => "NEW_SEGMENT_VERSION_NOT_REGISTERED",
        QuarantineReason::DurableSuspendSwallowed => "DURABLE_SUSPEND_SWALLOWED",
        QuarantineReason::StepStartDeploymentProblem => "STEP_START_DEPLOYMENT_PROBLEM",
        QuarantineReason::DatabaseStatementRefused => "DATABASE_STATEMENT_REFUSED",
        QuarantineReason::NewSegmentDropsBufferedSignal => "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL",
        QuarantineReason::NewSegmentChangesRunLimit => "NEW_SEGMENT_CHANGES_RUN_LIMIT",
        QuarantineReason::ReturnTypeMismatch => "RETURN_TYPE_MISMATCH",
        QuarantineReason::ReturnNotATaskResult => "RETURN_NOT_A_TASK_RESULT",
        QuarantineReason::ReturnValueNotStorable => "RETURN_VALUE_NOT_STORABLE",
        QuarantineReason::ReturnTextNotJson => "RETURN_TEXT_NOT_JSON",
        QuarantineReason::ResultDoesNotReadBack => "RESULT_DOES_NOT_READ_BACK",
        QuarantineReason::ResultRefusedByValueCodec => "RESULT_REFUSED_BY_VALUE_CODEC",
    }
}

/// The root run of a cohort from its id text. A run of another definition is refused by the call that uses it.
fn root_run(
    root_id_text: &str,
) -> Result<GraphRunRef<CohortInput, CohortSummaryOutput>, GenomicsOpsError> {
    let root_id: WorkflowRunId = root_id_text
        .parse()
        .map_err(|invalid| to_ops_error(&invalid))?;
    Ok(GenomicsPipeline::ref_of(root_id))
}

/// Checks the sample count and the sample ids BEFORE any run starts. One key per cohort: a repeated start returns
/// the same run and makes no second child.
pub async fn start_cohort_pipeline(
    app: &Client,
    cohort_id: String,
    samples: Vec<SampleSpec>,
) -> Result<StartedCohortRun, GenomicsOpsError> {
    let validated =
        validate_cohort_input(cohort_id.clone(), samples).map_err(GenomicsOpsError::Validation)?;
    let key = cohort_start_key(&cohort_id);

    // A keyed start is safe to make again: a lost reply is repaired by the same start with the same key.
    let first = app
        .start_keyed(
            GenomicsPipeline::call(validated.clone()),
            Once::keep(key.clone(), COHORT_KEY_KEPT),
        )
        .await;
    let outcome = match first {
        KeyedStartOutcome::MaybeKeyedStarted(_) => {
            app.start_keyed(
                GenomicsPipeline::call(validated),
                Once::keep(key, COHORT_KEY_KEPT),
            )
            .await
        }
        other => other,
    };

    match outcome {
        KeyedStartOutcome::Started(started) => Ok(StartedCohortRun {
            run_id_text: started.run.id().to_string(),
            already_started: false,
        }),
        KeyedStartOutcome::AlreadyStarted(already) => Ok(StartedCohortRun {
            run_id_text: already.run.id().to_string(),
            already_started: true,
        }),
        KeyedStartOutcome::KeyConflict(conflict) => {
            Err(GenomicsOpsError::CohortStartedWithOtherSamples {
                existing_run_id: conflict.run.id().to_string(),
            })
        }
        KeyedStartOutcome::NotStarted(reason) => Err(to_ops_error(&reason)),
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Stops a whole cohort tree from the root run id alone. Completed children keep their results; open children are
/// cancelled and their late results are dropped.
pub async fn stop_tree_by_root_id(
    app: &Client,
    root_id_text: &str,
    reason: &str,
) -> Result<TreeStopReport, GenomicsOpsError> {
    let root_ref = root_run(root_id_text)?;

    // A command is safe to make again: a lost reply is repaired by the same cancel.
    let first = app
        .cancel(&root_ref, RunningSteps::StopRunningSteps, reason)
        .await;
    let outcome = match first {
        CommandOutcome::MaybeApplied(_) => {
            app.cancel(&root_ref, RunningSteps::StopRunningSteps, reason)
                .await
        }
        other => other,
    };
    let root = match outcome {
        CommandOutcome::Applied { .. } => RootStop::CancelApplied,
        CommandOutcome::AlreadyInTargetState => RootStop::CancelAlreadyApplied,
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(_)) => {
            RootStop::AlreadyEnded
        }
        CommandOutcome::NotApplied(other) => return Err(to_ops_error(&other)),
        CommandOutcome::MaybeApplied(maybe) => return Err(to_ops_error(&maybe.reason)),
    };

    let mut kept_completed_children = Vec::new();
    let mut stopped_or_stopping_children = Vec::new();
    let filter = RunFilter::children_of(&root_ref);
    let mut page_request = PageRequest::first(PAGE_SIZE);
    loop {
        let page = app
            .ops()
            .list_runs(filter.clone(), page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;
        for summary in page.items {
            let id_text = match &summary {
                RunSummary::Task(row) => row.run_id.to_string(),
                RunSummary::Workflow(row) => row.run_id.to_string(),
            };
            match end_of_summary(&summary) {
                Some(RunEndKind::Completed) => kept_completed_children.push(id_text),
                Some(RunEndKind::Cancelled)
                | Some(RunEndKind::Failed)
                | Some(RunEndKind::DeadlinePassed)
                | None => stopped_or_stopping_children.push(id_text),
            }
        }
        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, PAGE_SIZE),
            None => break,
        }
    }

    Ok(TreeStopReport {
        root_run_id: root_id_text.to_string(),
        root,
        kept_completed_children,
        stopped_or_stopping_children,
    })
}

/// Counts the sample runs of one cohort that hold, or wait for, a place of the per-cohort limit.
async fn count_limit_runs(
    app: &Client,
    cohort_id: &str,
    role: LimitRole,
) -> Result<u32, GenomicsOpsError> {
    let mut count = 0;
    let mut page_request = PageRequest::first(PAGE_SIZE);
    loop {
        let page = app
            .limits()
            .list_runs(
                SAMPLE_CONCURRENCY_LIMIT_NAME,
                LimitKey::Text(cohort_id),
                Some(role),
                page_request,
            )
            .await
            .map_err(|reason| to_ops_error(&reason))?;
        count += page.items.len() as u32;
        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, PAGE_SIZE),
            None => return Ok(count),
        }
    }
}

fn quarantined_child_info(child_run_id: String, quarantine: Quarantine) -> QuarantinedChildInfo {
    QuarantinedChildInfo {
        child_run_id,
        reason: quarantine_reason_label(quarantine.reason).to_string(),
        detail: quarantine.detail,
    }
}

/// Reads a cohort tree from the root run id alone: quarantined children (for example `GraphBuildRefused` after a
/// code change), open children, and the places of the 50-at-once limit.
pub async fn inspect_cohort_tree(
    app: &Client,
    root_id_text: &str,
    cohort_id: &str,
) -> Result<CohortTreeInspection, GenomicsOpsError> {
    let root_ref = root_run(root_id_text)?;
    let root_state = app
        .state(&root_ref)
        .await
        .map_err(|reason| to_ops_error(&reason))?;

    let mut total_children = 0;
    let mut completed_children = 0;
    let mut active_children = 0;
    let mut cancelled_children = 0;
    let mut quarantined_children = Vec::new();

    let filter = RunFilter::children_of(&root_ref);
    let mut page_request = PageRequest::first(PAGE_SIZE);
    loop {
        let page = app
            .ops()
            .list_runs(filter.clone(), page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;
        for summary in page.items {
            total_children += 1;
            let end = end_of_summary(&summary);
            match end {
                Some(RunEndKind::Completed) => completed_children += 1,
                Some(RunEndKind::Cancelled) => cancelled_children += 1,
                Some(RunEndKind::Failed) | Some(RunEndKind::DeadlinePassed) => {}
                None => match summary {
                    RunSummary::Workflow(row) => match row.state {
                        WorkflowRunState::Open(open) => match open.code {
                            WorkflowRunOpenCode::Active => active_children += 1,
                            WorkflowRunOpenCode::Ending => {}
                        },
                        WorkflowRunState::Quarantined(quarantined) => quarantined_children.push(
                            quarantined_child_info(row.run_id.to_string(), quarantined.quarantine),
                        ),
                        WorkflowRunState::QuarantinedWhilePaused(quarantined) => {
                            quarantined_children.push(quarantined_child_info(
                                row.run_id.to_string(),
                                quarantined.quarantine,
                            ))
                        }
                        WorkflowRunState::Paused(_) | WorkflowRunState::Ended(_) => {}
                    },
                    RunSummary::Task(_) => {}
                },
            }
        }
        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, PAGE_SIZE),
            None => break,
        }
    }

    let samples_holding_place = count_limit_runs(app, cohort_id, LimitRole::HoldsPlace).await?;
    let samples_waiting_for_place =
        count_limit_runs(app, cohort_id, LimitRole::WaitsForPlace).await?;

    Ok(CohortTreeInspection {
        root_run_id: root_id_text.to_string(),
        root_state: workflow_state_label(&root_state.state).to_string(),
        total_children,
        completed_children,
        active_children,
        cancelled_children,
        quarantined_children,
        samples_holding_place,
        samples_waiting_for_place,
    })
}
