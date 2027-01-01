use perennial::{
    Client, Config, Database, LiveCheckAnswer, Reason, Worker, WorkerExitCode, WorkerStopCause,
    sets::{OpsReadReason, ServeInvalid, ServeReason},
};

use super::ci_check::{definitions, problem_to_diagnostic};
use super::domain::WorkerStartupOutcome;

fn exit_code_number(code: WorkerExitCode) -> u8 {
    match code {
        WorkerExitCode::Stopped => 0,
        WorkerExitCode::ConfigInvalid => 1,
        WorkerExitCode::WorkerConfigMissing => 2,
        WorkerExitCode::DeploymentProblem => 3,
        WorkerExitCode::TransientError => 4,
        WorkerExitCode::SelfStoppedByLiveness => 5,
        WorkerExitCode::ModuleImportFailed => 6,
        WorkerExitCode::DeploymentProblemMayClear => 9,
        WorkerExitCode::UsageInvalid => 64,
        WorkerExitCode::WorkerDefect => 70,
    }
}

fn exit_code_of_serve(reason: &ServeReason) -> WorkerExitCode {
    match reason {
        ServeReason::InvalidCall(invalid) if invalid.code == ServeInvalid::WorkerConfigMissing => {
            WorkerExitCode::WorkerConfigMissing
        }
        ServeReason::InvalidCall(_) => WorkerExitCode::ConfigInvalid,
        ServeReason::DeployError(_) => WorkerExitCode::DeploymentProblem,
        ServeReason::TransientError(_) => WorkerExitCode::TransientError,
    }
}

fn exit_code_of_live_check(reason: &OpsReadReason) -> WorkerExitCode {
    match reason {
        OpsReadReason::DeployError(_) => WorkerExitCode::DeploymentProblem,
        OpsReadReason::TransientError(_) => WorkerExitCode::TransientError,
    }
}

fn outcome_without_problems(exit: WorkerExitCode, message: String) -> WorkerStartupOutcome {
    WorkerStartupOutcome {
        exit_code_number: exit_code_number(exit),
        message,
        problems: Vec::new(),
    }
}

/// Checks the task and worker settings before the worker serves any work. A bad profile stops at once with every
/// diagnostic listed.
pub async fn validate_and_run_worker(
    database_url: &str,
    profile_label: &str,
    worker: Worker,
) -> WorkerStartupOutcome {
    let config = Config::new(Database::new(database_url)).worker(worker);
    let app = match Client::create(definitions(), config) {
        Ok(client) => client,
        Err(invalid) => {
            return WorkerStartupOutcome {
                exit_code_number: exit_code_number(WorkerExitCode::ConfigInvalid),
                message: format!("Worker profile '{profile_label}' failed static validation"),
                problems: invalid
                    .problems
                    .iter()
                    .map(|p| problem_to_diagnostic(profile_label, p))
                    .collect(),
            };
        }
    };

    match app.ops().check_live().await {
        Ok(LiveCheckAnswer::LiveCheckPassed { .. }) => {}
        Ok(LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        }) => {
            app.close().await;
            return WorkerStartupOutcome {
                exit_code_number: exit_code_number(WorkerExitCode::DeploymentProblem),
                message: format!("Worker profile '{profile_label}' failed live pre-start checks"),
                problems: problems
                    .iter()
                    .chain(findings.iter())
                    .map(|p| problem_to_diagnostic(profile_label, p))
                    .collect(),
            };
        }
        Err(reason) => {
            app.close().await;
            let message = format!(
                "Pre-start check refused ({}): {}",
                reason.code().text(),
                reason.detail().unwrap_or("")
            );
            return outcome_without_problems(exit_code_of_live_check(&reason), message);
        }
    }

    let outcome = match app.serve().await {
        Ok(stopped) => {
            let cause = match stopped.cause {
                WorkerStopCause::StopSignal => "stop signal",
                WorkerStopCause::DrainRequest => "drain request",
            };
            outcome_without_problems(
                WorkerExitCode::Stopped,
                format!(
                    "Worker stopped cleanly after {cause} at {}",
                    stopped.stopped_at
                ),
            )
        }
        Err(reason) => outcome_without_problems(
            exit_code_of_serve(&reason),
            format!(
                "Worker refused to run ({}): {}",
                reason.code().text(),
                reason.detail().unwrap_or("")
            ),
        ),
    };
    app.close().await;
    outcome
}
