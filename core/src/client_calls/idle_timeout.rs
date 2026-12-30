//! The check problem of an idle transaction timeout that does not protect a worker:
//! the live check gives it, and the start of a worker logs it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::check_words::problem::{
    CheckProblem, CheckSeverity, NoSourceCause, ProblemLocation,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_store::broker::ops::server_settings::IdleTimeoutFinding;

/// The check problem of `finding`. Pure.
pub(crate) fn idle_timeout_problem(finding: IdleTimeoutFinding) -> CheckProblem {
    let (code, detail) = match finding {
        IdleTimeoutFinding::Off => (
            CheckProblemCode::IdleTransactionTimeoutOff,
            "idle_in_transaction_session_timeout is 0: a frozen client holds its locks".to_owned(),
        ),
        IdleTimeoutFinding::NotBelowWakeUpTimeLimit {
            idle_timeout,
            wake_up_time_limit,
        } => (
            CheckProblemCode::IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
            format!(
                "idle_in_transaction_session_timeout is {idle_timeout:?}; the wake-up time \
                 limit is {wake_up_time_limit:?}"
            ),
        ),
    };
    CheckProblem::new(
        code,
        CheckSeverity::Problem,
        "server",
        &detail,
        ProblemLocation::no_source(NoSourceCause::ServerSetting),
    )
}
