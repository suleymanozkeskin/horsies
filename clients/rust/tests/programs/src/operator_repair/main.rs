//! Operator repair tool: list up to 100 quarantined runs of one workflow name across all versions and act by reason.

use horsies::{Client, PageRequest, QuarantineReason, RunFilter, RunId};

use crate::operator_repair::app::{build_app, exit_with};
use crate::operator_repair::commands::{move_run_to_version, unblock_run};
use crate::operator_repair::domain::{RepairAction, RepairRecord};

const MAX_RUNS: u32 = 100;
const TARGET_VERSION: u16 = 2;

pub async fn repair_quarantined_runs(
    app: &Client,
    workflow_name: &str,
) -> Result<Vec<RepairRecord>, String> {
    let filter = RunFilter::quarantined().name(workflow_name);
    let page_request = PageRequest::first(MAX_RUNS);
    let page = match app.ops().list_runs(filter, page_request).await {
        Ok(page) => page,
        Err(refusal) => return Err(format!("list_runs refused: {refusal}")),
    };

    let mut records = Vec::new();
    for summary in page.items {
        let state = summary.state;
        match summary.run {
            RunId::Workflow(workflow_id) => {
                let run_id_text = workflow_id.to_text();
                let action = match summary.quarantine {
                    Some(quarantine) => {
                        println!(
                            "run {run_id_text}: state={state}, version={:?}, quarantine_id={}, reason={:?}",
                            summary.workflow_version, quarantine.id, quarantine.reason,
                        );
                        match quarantine.reason {
                            QuarantineReason::WorkflowCodeRaised => {
                                unblock_run(
                                    app,
                                    workflow_id,
                                    &quarantine.id,
                                    "workflow code fix deployed",
                                )
                                .await
                            }
                            QuarantineReason::StepInputChanged => {
                                move_run_to_version(
                                    app,
                                    workflow_id,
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
                            | QuarantineReason::GraphBuilderNotOnWorker
                            | QuarantineReason::GraphBuildRefused
                            | QuarantineReason::WakeUpEndNotRecorded
                            | QuarantineReason::EndHookTargetNotInDefinitions
                            | QuarantineReason::NewSegmentVersionNotRegistered
                            | QuarantineReason::DurableSuspendSwallowed
                            | QuarantineReason::StepStartDeploymentProblem) => {
                                println!("leaving run {run_id_text} alone (reason: {reason:?})");
                                RepairAction::LeftAlone {
                                    reason: format!("{reason:?}"),
                                }
                            }
                        }
                    }
                    None => {
                        println!(
                            "run {run_id_text}: state={state}, quarantine=none; leaving alone"
                        );
                        RepairAction::LeftAlone {
                            reason: "no quarantine present".to_string(),
                        }
                    }
                };
                records.push(RepairRecord {
                    run_id: run_id_text,
                    action,
                });
            }
            RunId::Task(task_id) => {
                let run_id_text = task_id.to_text();
                println!("run {run_id_text}: state={state}, not a workflow run; leaving alone");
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
