//! The exit numbers of a worker against those of a check.

use crate::worker::run_end::WorkerExitCode;
use perennial_core_model::check_words::exit_code::CheckExitCode;

/// The core names the numbers 0 to 5 and 70 of a worker. The clients give the
/// other numbers of `worker` (6, 9 and 64), and their tests compare those with
/// this set.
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
            (CheckExitCode::Transient, WorkerExitCode::TransientError),
            (CheckExitCode::CheckCrashed, WorkerExitCode::WorkerDefect),
        ]
    );
}
