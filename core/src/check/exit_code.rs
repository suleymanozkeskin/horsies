//! The exit status of the command `perennial check` and `perennial check --live`:
//! one closed set for the three clients.
//!
//! The number of each variant is part of the command line contract: a
//! program that runs the command reads it. A number has one meaning over all
//! commands: an end that `worker` has too has the number of `WorkerExitCode`,
//! and an end that only `check` has takes a number that `worker` never gives.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// How a `check` command ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckExitCode {
    /// The check ran and listed no problem and no finding (`0`).
    Passed,
    /// The deployment refused the live check, so it did not run (`3`).
    DeploymentProblem,
    /// A live check could not run for a cause that may clear (`4`).
    Transient,
    /// The module of the app raised when the command loaded it, or it holds
    /// nothing to check (`6`).
    AppImportRaised,
    /// The check ran and listed findings only (`7`). It is not `1`: a language
    /// runtime ends with `1` after an error that nobody caught, and a CI job
    /// that accepts findings must not accept such a crash.
    Findings,
    /// The check ran and listed at least one problem (`8`).
    Problems,
    /// The command line was called wrong: `EX_USAGE` of `sysexits.h` (`64`).
    UsageInvalid,
    /// The check did not come to an end: a defect stopped it. `EX_SOFTWARE` of
    /// `sysexits.h` (`70`), the number that a crashed `worker` command gives
    /// too. A CI job that accepts findings does not accept it.
    CheckCrashed,
}

/// Why a check command could not list anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NotRunCause {
    /// The live check hit a fault that may clear.
    TransientFault,
    /// The deployment refused the live check.
    DeployRefusal,
}

impl CheckExitCode {
    /// Every variant.
    pub const ALL: [CheckExitCode; 8] = [
        CheckExitCode::Passed,
        CheckExitCode::DeploymentProblem,
        CheckExitCode::Transient,
        CheckExitCode::AppImportRaised,
        CheckExitCode::Findings,
        CheckExitCode::Problems,
        CheckExitCode::UsageInvalid,
        CheckExitCode::CheckCrashed,
    ];

    /// The exit status of the process. Pure.
    pub const fn number(self) -> u8 {
        match self {
            CheckExitCode::Passed => 0,
            CheckExitCode::DeploymentProblem => 3,
            CheckExitCode::Transient => 4,
            CheckExitCode::AppImportRaised => 6,
            CheckExitCode::Findings => 7,
            CheckExitCode::Problems => 8,
            CheckExitCode::UsageInvalid => 64,
            CheckExitCode::CheckCrashed => 70,
        }
    }

    /// The wire text of the variant. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            CheckExitCode::Passed => "PASSED",
            CheckExitCode::DeploymentProblem => "DEPLOYMENT_PROBLEM",
            CheckExitCode::Transient => "TRANSIENT",
            CheckExitCode::AppImportRaised => "APP_IMPORT_RAISED",
            CheckExitCode::Findings => "FINDINGS",
            CheckExitCode::Problems => "PROBLEMS",
            CheckExitCode::UsageInvalid => "USAGE_INVALID",
            CheckExitCode::CheckCrashed => "CHECK_CRASHED",
        }
    }

    /// The variant with the wire text `text`, or none for another text. Pure.
    pub fn from_text(text: &str) -> Option<CheckExitCode> {
        CheckExitCode::ALL
            .into_iter()
            .find(|code| code.as_text() == text)
    }

    /// The status of a check that listed `problems` problems that block and
    /// `findings` findings that do not: a problem is `Problems`, findings
    /// alone are `Findings`, and nothing is `Passed`. Pure.
    pub const fn of_listed(problems: usize, findings: usize) -> CheckExitCode {
        match (problems, findings) {
            (0, 0) => CheckExitCode::Passed,
            (0, _) => CheckExitCode::Findings,
            (_, _) => CheckExitCode::Problems,
        }
    }

    /// The status of a live check that could not run. Pure.
    pub const fn of_not_run(cause: NotRunCause) -> CheckExitCode {
        match cause {
            NotRunCause::TransientFault => CheckExitCode::Transient,
            NotRunCause::DeployRefusal => CheckExitCode::DeploymentProblem,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::run_end::WorkerExitCode;

    #[test]
    fn each_variant_has_its_number() {
        let numbers: Vec<(CheckExitCode, u8)> = CheckExitCode::ALL
            .into_iter()
            .map(|code| (code, code.number()))
            .collect();
        assert_eq!(
            numbers,
            vec![
                (CheckExitCode::Passed, 0),
                (CheckExitCode::DeploymentProblem, 3),
                (CheckExitCode::Transient, 4),
                (CheckExitCode::AppImportRaised, 6),
                (CheckExitCode::Findings, 7),
                (CheckExitCode::Problems, 8),
                (CheckExitCode::UsageInvalid, 64),
                (CheckExitCode::CheckCrashed, 70),
            ]
        );
    }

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

    #[test]
    fn no_two_variants_share_a_number_or_a_text() {
        for (index, code) in CheckExitCode::ALL.into_iter().enumerate() {
            for other in CheckExitCode::ALL.into_iter().skip(index + 1) {
                assert_ne!(code.number(), other.number(), "{code:?} and {other:?}");
                assert_ne!(code.as_text(), other.as_text(), "{code:?} and {other:?}");
            }
        }
    }

    #[test]
    fn a_wire_text_reads_back_to_its_variant_and_another_text_to_none() {
        for code in CheckExitCode::ALL {
            assert_eq!(CheckExitCode::from_text(code.as_text()), Some(code));
        }
        assert_eq!(CheckExitCode::from_text("passed"), None);
        assert_eq!(CheckExitCode::from_text(""), None);
    }

    #[test]
    fn a_listed_check_ends_by_its_worst_entry() {
        assert_eq!(CheckExitCode::of_listed(0, 0), CheckExitCode::Passed);
        assert_eq!(CheckExitCode::of_listed(0, 3), CheckExitCode::Findings);
        assert_eq!(CheckExitCode::of_listed(1, 0), CheckExitCode::Problems);
        assert_eq!(CheckExitCode::of_listed(2, 5), CheckExitCode::Problems);
    }

    #[test]
    fn a_live_check_that_did_not_run_ends_by_its_cause() {
        assert_eq!(
            CheckExitCode::of_not_run(NotRunCause::TransientFault),
            CheckExitCode::Transient
        );
        assert_eq!(
            CheckExitCode::of_not_run(NotRunCause::DeployRefusal),
            CheckExitCode::DeploymentProblem
        );
    }
}
