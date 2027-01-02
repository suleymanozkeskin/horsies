//! The closed exit codes of the worker process, for the three clients.
//!
//! - `0` (`STOPPED`): clean shutdown after operator drain or signal.
//! - `1` (`CONFIG_INVALID`): invalid configuration or liveness timing.
//! - `2` (`WORKER_CONFIG_MISSING`): worker started without a configured profile/role.
//! - `3` (`DEPLOYMENT_PROBLEM`): the deployment refused the worker for a cause
//!   that stays until a person changes it.
//! - `4` (`TRANSIENT_ERROR`): a cause that may clear, or the start timeout exhausted.
//! - `5` (`SELF_STOPPED_BY_LIVENESS`): monotonic liveness watchdog self-stop or
//!   reaper death declaration.
//! - `70` (`WORKER_DEFECT`): a defect ended the worker (`EX_SOFTWARE`).
//!
//! The clients give `6` (the import of the module raised), `9` (a deployment
//! problem whose cause can pass, by `DeployCode::cause_passes`) and `64` (a
//! command line called wrong) themselves.

use crate::worker::liveness::SELF_STOPPED_BY_LIVENESS_EXIT_CODE;
use perennial_core_model::check_words::exit_code::EX_SOFTWARE;

/// The exit code of a worker that a defect ended: `EX_SOFTWARE`.
const WORKER_DEFECT_EXIT_CODE: i32 = EX_SOFTWARE as i32;

/// Closed process exit codes for the worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum WorkerExitCode {
    /// Clean operator stop or drain completion (`0`).
    Stopped = 0,
    /// Invalid configuration (`1`).
    ConfigInvalid = 1,
    /// Worker configuration or profile missing (`2`).
    WorkerConfigMissing = 2,
    /// Non-retryable deployment, schema, registration, or child-pool problem (`3`).
    DeploymentProblem = 3,
    /// A cause that may clear, or the start retry budget exhausted (`4`).
    TransientError = 4,
    /// Fail-closed self-stop triggered by worker liveness watchdog (`5`).
    SelfStoppedByLiveness = SELF_STOPPED_BY_LIVENESS_EXIT_CODE,
    /// A defect of the engine ended the worker, for example repeated defects of
    /// a child slot or a service loop that died (`70`). The settings were
    /// accepted, and a start of the worker again can repair it.
    WorkerDefect = WORKER_DEFECT_EXIT_CODE,
}

impl WorkerExitCode {
    /// Every variant.
    pub const ALL: [WorkerExitCode; 7] = [
        WorkerExitCode::Stopped,
        WorkerExitCode::ConfigInvalid,
        WorkerExitCode::WorkerConfigMissing,
        WorkerExitCode::DeploymentProblem,
        WorkerExitCode::TransientError,
        WorkerExitCode::SelfStoppedByLiveness,
        WorkerExitCode::WorkerDefect,
    ];

    /// Numeric OS process exit code. Pure.
    pub const fn code(self) -> i32 {
        self as i32
    }

    /// The exit status of the process as a byte, as `std::process::ExitCode`
    /// takes it: every code of the table is within `0..=255`. Pure.
    pub const fn number(self) -> u8 {
        self.code() as u8
    }

    /// Wire / diagnostic label for this exit code. Pure.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "STOPPED",
            Self::ConfigInvalid => "CONFIG_INVALID",
            Self::WorkerConfigMissing => "WORKER_CONFIG_MISSING",
            Self::DeploymentProblem => "DEPLOYMENT_PROBLEM",
            Self::TransientError => "TRANSIENT_ERROR",
            Self::SelfStoppedByLiveness => "SELF_STOPPED_BY_LIVENESS",
            Self::WorkerDefect => "WORKER_DEFECT",
        }
    }

    /// Decodes a numeric OS exit code back to [`WorkerExitCode`]. Pure.
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Stopped),
            1 => Some(Self::ConfigInvalid),
            2 => Some(Self::WorkerConfigMissing),
            3 => Some(Self::DeploymentProblem),
            4 => Some(Self::TransientError),
            SELF_STOPPED_BY_LIVENESS_EXIT_CODE => Some(Self::SelfStoppedByLiveness),
            WORKER_DEFECT_EXIT_CODE => Some(Self::WorkerDefect),
            _ => None,
        }
    }

    /// The variant with the wire text `text` ([`Self::as_str`]), or none for
    /// another text. Pure.
    pub fn from_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|code| code.as_str() == text)
    }
}

// Every code of the table is an exit status of a process: within `0..=255`.
const _: () = {
    let mut index = 0;
    while index < WorkerExitCode::ALL.len() {
        let code = WorkerExitCode::ALL[index].code();
        assert!(code >= 0 && code <= 255, "a worker exit code is a byte");
        index += 1;
    }
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_exit_codes_match_public_contract() {
        let pairs = [
            (WorkerExitCode::Stopped, 0, "STOPPED"),
            (WorkerExitCode::ConfigInvalid, 1, "CONFIG_INVALID"),
            (
                WorkerExitCode::WorkerConfigMissing,
                2,
                "WORKER_CONFIG_MISSING",
            ),
            (WorkerExitCode::DeploymentProblem, 3, "DEPLOYMENT_PROBLEM"),
            (WorkerExitCode::TransientError, 4, "TRANSIENT_ERROR"),
            (
                WorkerExitCode::SelfStoppedByLiveness,
                5,
                "SELF_STOPPED_BY_LIVENESS",
            ),
            (WorkerExitCode::WorkerDefect, 70, "WORKER_DEFECT"),
        ];
        for (variant, expected_code, expected_label) in pairs {
            assert_eq!(variant.code(), expected_code);
            assert_eq!(variant.as_str(), expected_label);
            assert_eq!(WorkerExitCode::from_code(expected_code), Some(variant));
            assert_eq!(WorkerExitCode::from_text(expected_label), Some(variant));
            assert_eq!(i32::from(variant.number()), expected_code);
        }
        assert_eq!(pairs.len(), WorkerExitCode::ALL.len());
        assert_eq!(WorkerExitCode::from_text("DEFECT"), None);
        assert_eq!(WorkerExitCode::from_code(7), None);
        assert_eq!(WorkerExitCode::from_code(99), None);
    }
}

#[cfg(test)]
mod check_number_tests;
