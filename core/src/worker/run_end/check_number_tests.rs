//! The exit numbers of a worker against those of a check.

use crate::worker::run_end::WorkerExitCode;
use perennial_core_model::check_words::exit_code::CheckExitCode;

/// The core ends a worker with 0 to 5. The clients give the other numbers of
/// `worker` (6, 64 and 70), and their tests compare those with this set.
#[test]
fn a_number_that_the_core_gives_for_a_worker_means_the_same_for_a_check() {
    let shared: Vec<(CheckExitCode, WorkerExitCode)> = CheckExitCode::ALL
        .into_iter()
        .filter_map(|code| {
            WorkerExitCode::from_code(i32::from(code.number())).map(|worker| (code, worker))
        })
        .collect();
    assert_eq!(
        shared,
        vec![
            (CheckExitCode::Passed, WorkerExitCode::Stopped),
            (
                CheckExitCode::DeploymentProblem,
                WorkerExitCode::DeploymentProblem
            ),
            (
                CheckExitCode::Transient,
                WorkerExitCode::DatabaseUnreachable
            ),
        ]
    );
}
