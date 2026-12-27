//! Operator repair tool: list up to 100 quarantined runs of one workflow name across all versions and act by reason.

use perennial::{Client, PageRequest, QuarantineReason, RunFilter, RunSummary, WorkflowRunState};

use crate::operator_repair::app::{build_app, exit_with};
use crate::operator_repair::commands::{move_run_to_version, unblock_run};
use crate::operator_repair::domain::{RepairAction, RepairRecord};

const MAX_RUNS: u32 = 100;
const TARGET_VERSION: u16 = 2;

pub async fn repair_quarantined_runs(
    app: &Client,
    workflow_name: &str,
) -> Result<Vec<RepairRecord>, String> {
    let filter = RunFilter::quarantined_workflow_runs().name(workflow_name);
    let page_request = PageRequest::first(MAX_RUNS);
    let page = match app.ops().list_runs(filter, page_request).await {
        Ok(page) => page,
        Err(reason) => return Err(format!("list_runs not read: {reason}")),
    };

    let mut records = Vec::new();
    for summary in page.items {
        match summary {
            RunSummary::Workflow(row) => {
                let run_id_text = row.run_id.to_string();
                let state = &row.state;
                let quarantine = match state {
                    WorkflowRunState::Quarantined(quarantined) => Some(&quarantined.quarantine),
                    WorkflowRunState::QuarantinedWhilePaused(quarantined) => {
                        Some(&quarantined.quarantine)
                    }
                    WorkflowRunState::Open(_)
                    | WorkflowRunState::Paused(_)
                    | WorkflowRunState::Ended(_) => None,
                };
                let action = match quarantine {
                    Some(quarantine) => {
                        println!(
                            "run {run_id_text}: state={state:?}, version={}, quarantine_id={}, reason={:?}",
                            row.workflow_version, quarantine.id, quarantine.reason,
                        );
                        match quarantine.reason {
                            QuarantineReason::WorkflowCodeRaised => {
                                unblock_run(
                                    app,
                                    row.run_id,
                                    &quarantine.id,
                                    "workflow code fix deployed",
                                )
                                .await
                            }
                            QuarantineReason::StepInputChanged => {
                                move_run_to_version(
                                    app,
                                    row.run_id,
                                    TARGET_VERSION,
                                    "move run to version 2 after step input change",
                                )
                                .await
                            }
                            reason @ (QuarantineReason::JournalMismatch
                            | QuarantineReason::WakeUpCrashLimitReached
                            | QuarantineReason::StepNotInDefinitions
                            | QuarantineReason::SentRunNotInDefinitions
                            | QuarantineReason::ObservedRunNotInDefinitions
                            | QuarantineReason::SegmentFull
                            | QuarantineReason::RecordUnreadable
                            | QuarantineReason::GraphBuildRefused
                            | QuarantineReason::WakeUpEndNotRecorded
                            | QuarantineReason::EndHookTargetNotInDefinitions
                            | QuarantineReason::NewSegmentVersionNotRegistered
                            | QuarantineReason::DurableSuspendSwallowed
                            | QuarantineReason::StepStartDeploymentProblem
                            | QuarantineReason::DatabaseStatementRefused
                            | QuarantineReason::NewSegmentDropsBufferedSignal
                            | QuarantineReason::NewSegmentChangesRunLimit
                            | QuarantineReason::ReturnTypeMismatch
                            | QuarantineReason::ReturnNotATaskResult
                            | QuarantineReason::ReturnValueNotStorable
                            | QuarantineReason::ReturnTextNotJson
                            | QuarantineReason::ResultDoesNotReadBack
                            | QuarantineReason::ResultRefusedByValueCodec) => {
                                println!("leaving run {run_id_text} alone (reason: {reason:?})");
                                RepairAction::LeftAlone {
                                    reason: format!("{reason:?}"),
                                }
                            }
                        }
                    }
                    None => {
                        println!(
                            "run {run_id_text}: state={state:?}, not quarantined; leaving alone"
                        );
                        RepairAction::LeftAlone {
                            reason: "not quarantined".to_string(),
                        }
                    }
                };
                records.push(RepairRecord {
                    run_id: run_id_text,
                    action,
                });
            }
            RunSummary::Task(row) => {
                let run_id_text = row.run_id.to_string();
                println!(
                    "run {run_id_text}: state={:?}, not a workflow run; leaving alone",
                    row.state
                );
                records.push(RepairRecord {
                    run_id: run_id_text,
                    action: RepairAction::LeftAlone {
                        reason: "task run".to_string(),
                    },
                });
            }
        }
    }

    for record in &records {
        println!("{}: {}", record.run_id, record.action.describe());
    }
    Ok(records)
}

pub async fn run(workflow_name: &str) {
    let app = build_app();
    let result = repair_quarantined_runs(&app, workflow_name).await;
    app.close().await;
    match result {
        Ok(_records) => {}
        Err(message) => exit_with(message),
    }
}
