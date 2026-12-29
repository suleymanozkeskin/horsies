use perennial::{
    CheckProblemCode, Client, CommandApplied, CommandOutcome, DurableFunction, LiveCheckAnswer,
    PageRequest, QuarantineReason, Reason, ReplayAnswer, RunFilter, RunSummary, Timestamp,
    WorkflowRunState, sets::UnblockReason,
};

use crate::domain::{
    BulkUnblockEntry, BulkUnblockReport, LogisticsOpsError, PerRunUnblockStatus,
    PreDeployCheckReport, ReplayMismatchSummary, ReplayVerdict,
};
use crate::workflow::RouteShipmentV1;

const PAGE_SIZE: u32 = 200;

fn to_ops_error(reason: &impl Reason) -> LogisticsOpsError {
    LogisticsOpsError {
        code: reason.code().to_string(),
        retry_guidance: reason.retry().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

/// Pre-deploy gate: checks the candidate build against the live database (a deploy that drops a version with open
/// runs is refused) and replays the open runs to confirm that this build quarantines none of them.
pub async fn run_pre_deploy_checks(
    app: &Client,
    max_replay_runs: u32,
) -> Result<PreDeployCheckReport, LogisticsOpsError> {
    let mut dropped_version_problems = Vec::new();
    let mut other_live_problems = Vec::new();

    match app
        .ops()
        .check_live()
        .await
        .map_err(|reason| to_ops_error(&reason))?
    {
        LiveCheckAnswer::LiveCheckPassed { .. } => {}
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => {
            for problem in problems.into_iter().chain(findings) {
                let text = format!(
                    "{:?} on {}: {}",
                    problem.code, problem.subject, problem.detail
                );
                if problem.code == CheckProblemCode::VersionWithOpenRunsRemoved {
                    dropped_version_problems.push(text);
                } else {
                    other_live_problems.push(text);
                }
            }
        }
    }

    let replay = match app
        .ops()
        .replay_test(max_replay_runs)
        .await
        .map_err(|reason| to_ops_error(&reason))?
    {
        ReplayAnswer::ReplayClean { report } => ReplayVerdict::Clean {
            tested: report.tested,
        },
        ReplayAnswer::ReplayFoundProblems { groups, .. } => ReplayVerdict::FoundProblems {
            mismatches: groups
                .iter()
                .map(|group| ReplayMismatchSummary {
                    workflow_name: group.workflow_name.clone(),
                    workflow_version: group.workflow_version,
                    first_difference: group.first_difference.clone(),
                    affected_total: group.total,
                    sample_run_ids: group.runs.iter().map(|id| id.to_string()).collect(),
                })
                .collect(),
        },
        ReplayAnswer::ReplayIncomplete { report } => ReplayVerdict::Incomplete {
            tested: report.tested,
            not_tested: report.not_tested,
            could_not_test: report.could_not_test.iter().map(|group| group.total).sum(),
        },
    };

    let registered = app
        .ops()
        .registered_workflow(RouteShipmentV1::NAME, None)
        .await
        .map_err(|reason| to_ops_error(&reason))?;
    let registered_versions = registered
        .versions
        .iter()
        .map(|version| version.version)
        .collect();

    let replay_clean = matches!(replay, ReplayVerdict::Clean { .. });
    let safe_to_deploy =
        dropped_version_problems.is_empty() && other_live_problems.is_empty() && replay_clean;

    Ok(PreDeployCheckReport {
        safe_to_deploy,
        dropped_version_problems,
        other_live_problems,
        replay,
        registered_versions,
    })
}

/// Reads the database time before the fix is deployed, so the bulk unblock touches only the runs quarantined before
/// this cutoff and leaves newly started runs alone.
pub async fn capture_recovery_cutoff(app: &Client) -> Result<Timestamp, LogisticsOpsError> {
    app.ops()
        .database_time()
        .await
        .map_err(|reason| to_ops_error(&reason))
}

/// The status of one run after `unblock` was not applied.
fn unblock_not_applied(reason: &UnblockReason) -> PerRunUnblockStatus {
    match reason {
        UnblockReason::RunAlreadyEnded(_) => PerRunUnblockStatus::AlreadyEnded,
        UnblockReason::NotQuarantined(_) | UnblockReason::QuarantineNotCurrent(_) => {
            PerRunUnblockStatus::SkippedNotCurrentQuarantine
        }
        other => PerRunUnblockStatus::Refused {
            code: other.code().to_string(),
            detail: other.detail().unwrap_or_default().to_string(),
        },
    }
}

/// Unblocks the quarantined v1 runs that stopped for one `QuarantineReason` before `cutoff`, with one outcome per
/// run.
pub async fn bulk_unblock_before_cutoff(
    app: &Client,
    reason_filter: QuarantineReason,
    cutoff: Timestamp,
    operator_reason: &str,
) -> Result<BulkUnblockReport, LogisticsOpsError> {
    let cutoff_text = cutoff.to_rfc3339();
    let filter = RunFilter::quarantined_workflow_runs()
        .definition(RouteShipmentV1::definition())
        .reasons(&[reason_filter])
        .before(cutoff);

    let mut results = Vec::new();
    let mut page_request = PageRequest::first(PAGE_SIZE);

    loop {
        let page = app
            .ops()
            .list_runs(filter.clone(), page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;

        for summary in page.items {
            let row = match summary {
                RunSummary::Workflow(row) => row,
                RunSummary::Task(_) => continue,
            };
            let workflow_id = row.run_id;
            let quarantine = match row.state {
                WorkflowRunState::Quarantined(quarantined) => quarantined.quarantine,
                WorkflowRunState::QuarantinedWhilePaused(quarantined) => quarantined.quarantine,
                WorkflowRunState::Open(_)
                | WorkflowRunState::Paused(_)
                | WorkflowRunState::Ended(_) => continue,
            };
            if quarantine.reason != reason_filter {
                continue;
            }

            let run_id_text = workflow_id.to_string();
            let run_ref = RouteShipmentV1::ref_of(workflow_id);

            // A command is safe to make again: a lost reply is repaired by the same unblock.
            let first = app.unblock(&run_ref, &quarantine.id, operator_reason).await;
            let outcome = match first {
                CommandOutcome::MaybeApplied(_) => {
                    app.unblock(&run_ref, &quarantine.id, operator_reason).await
                }
                other => other,
            };
            let status = match outcome {
                CommandOutcome::Applied { applied_at } => PerRunUnblockStatus::Unblocked {
                    applied: CommandApplied::Applied { applied_at },
                },
                CommandOutcome::AlreadyInTargetState => PerRunUnblockStatus::Unblocked {
                    applied: CommandApplied::AlreadyInTargetState,
                },
                CommandOutcome::NotApplied(reason) => unblock_not_applied(&reason),
                CommandOutcome::MaybeApplied(maybe) => PerRunUnblockStatus::Refused {
                    code: maybe.reason.code().to_string(),
                    detail: maybe.reason.detail().unwrap_or_default().to_string(),
                },
            };

            results.push(BulkUnblockEntry {
                run_id_text,
                status,
            });
        }

        match page.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, PAGE_SIZE),
            None => break,
        }
    }

    Ok(BulkUnblockReport {
        cutoff_text,
        results,
    })
}
