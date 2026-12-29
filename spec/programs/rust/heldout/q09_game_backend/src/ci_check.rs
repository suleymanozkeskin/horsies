use std::time::Duration;

use perennial::{
    CheckSeverity, Client, Config, ConfigProblem, Database, Definitions, IsolatedProcesses,
    SharedAsyncProcesses, SharedProcessSpec, Worker, check,
};

use super::domain::{CiCheckReport, CiDiagnostic, DiagnosticSeverity};
use super::tasks::{GrantMatchReward, RunAntiCheatScan};

/// A placeholder URL for the offline check of a worker profile: `Client::create` does no I/O, so no database runs.
const CI_OFFLINE_DB_URL: &str = "postgres://ci@localhost:5432/perennial_ci_offline";

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<GrantMatchReward>()
        .blocking_task::<RunAntiCheatScan>()
}

pub fn rewards_worker_profile() -> Worker {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(30),
    };
    Worker::new("game-rewards-worker")
        .shared_async(SharedAsyncProcesses::new(spec))
        .beat_interval(Duration::from_secs(15))
        .self_stop_after(Duration::from_secs(60))
        .shutdown_wait_limit(Duration::from_secs(90))
}

pub fn anticheat_worker_profile() -> Worker {
    Worker::new("game-anticheat-worker")
        .isolated(IsolatedProcesses::new(8))
        .beat_interval(Duration::from_secs(15))
        .self_stop_after(Duration::from_secs(60))
        .shutdown_wait_limit(Duration::from_secs(120))
}

pub fn problem_to_diagnostic(source_profile: &str, problem: &ConfigProblem) -> CiDiagnostic {
    let severity = match problem.severity {
        CheckSeverity::Problem => DiagnosticSeverity::Problem,
        CheckSeverity::Finding => DiagnosticSeverity::Finding,
    };
    CiDiagnostic {
        source_profile: source_profile.to_string(),
        code: problem.code.text().to_string(),
        severity,
        subject: problem.subject.text.clone(),
        detail_and_fix_hint: problem.detail.clone(),
    }
}

/// The pull-request check: no database and no worker. Lists every definition problem and every worker-profile
/// problem on its own line.
pub fn run_pull_request_check(profiles: Vec<(&str, Worker)>) -> CiCheckReport {
    let mut diagnostics = Vec::new();
    let (definitions_checked, builders_run) = match check(&definitions()) {
        Ok(passed) => (passed.definitions, passed.builders_run),
        Err(invalid) => {
            for problem in &invalid.problems {
                diagnostics.push(problem_to_diagnostic("definitions", problem));
            }
            (0, 0)
        }
    };

    let profiles_checked = profiles.len() as u32;
    for (label, worker) in profiles {
        let config = Config::new(Database::new(CI_OFFLINE_DB_URL)).worker(worker);
        match Client::create(definitions(), config) {
            Ok(_client) => {}
            Err(invalid) => {
                for problem in &invalid.problems {
                    diagnostics.push(problem_to_diagnostic(label, problem));
                }
            }
        }
    }

    CiCheckReport {
        definitions_checked,
        builders_run,
        profiles_checked,
        diagnostics,
    }
}
