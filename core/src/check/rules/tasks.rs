//! The static rules about what a task declares: its retry codes, and the
//! loss codes of a policy that retries a crash. They read the typed
//! [`TaskCheckDeclaration`] that the client gives, never the stored text of the
//! options.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::{repeated, Found};
use crate::catalog::{BuiltInCode, PROCESS_LOSS_CODES};
use crate::check::{
    CheckProblemCode, RetryCodeDeclaration, RetryDeclaration, TaskCheckDeclaration,
    CHECK_INPUT_LIST_MAXIMUM,
};
use crate::core::task::options::retries_of_attempts;
use crate::worker::from_manifest::AppDefinitions;

/// The text of a retry code, for a message. Pure.
fn retry_code_text(code: &RetryCodeDeclaration) -> &str {
    match code {
        RetryCodeDeclaration::BuiltIn(built_in) => built_in.as_str(),
        RetryCodeDeclaration::Declared(text) => text,
    }
}

/// The task checks whose task the definitions do not list, and the lists that
/// are above their bound. Pure of everything but `found`.
fn input_problems(defs: &AppDefinitions, checks: &[TaskCheckDeclaration], found: &mut Found) {
    for check in checks {
        let owner = format!("task {}", check.task_name);
        if !defs.tasks.iter().any(|task| task.name == check.task_name) {
            found.add(
                CheckProblemCode::DefinitionReferencedNotListed,
                &owner,
                "the client gave the retry facts of a task that the definitions do not list",
            );
        }
        if let RetryDeclaration::RetryOn { codes, .. } = &check.retry {
            if codes.len() > CHECK_INPUT_LIST_MAXIMUM {
                found.add(
                    CheckProblemCode::DefinitionListAboveMaximum,
                    &owner,
                    &format!(
                        "`retry codes` has {} entries; the maximum is {CHECK_INPUT_LIST_MAXIMUM}",
                        codes.len()
                    ),
                );
            }
        }
    }
}

/// `RETRY_POLICY_HAS_NO_CODES`, `RETRY_CODE_NAMED_TWICE`,
/// `RETRY_CODE_NOT_DECLARED_BY_TASK`,
/// `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` and `VALUE_OUT_OF_BOUND` for the
/// attempts of a policy.
///
/// A policy that retries names at least one code (`Retry.none()` is the form
/// of no retry) and declares 2 to 32,767 attempts
/// ([`retries_of_attempts`]).
///
/// A retry code is named once. It is a retryable built-in code or an error
/// code that this task declares. A policy that retries the crash of the own
/// child process names every process loss code too.
pub(crate) fn retry_code_problems(
    defs: &AppDefinitions,
    checks: &[TaskCheckDeclaration],
    found: &mut Found,
) {
    input_problems(defs, checks, found);
    for check in checks {
        let RetryDeclaration::RetryOn {
            codes,
            max_attempts,
        } = &check.retry
        else {
            continue;
        };
        let owner = format!("task {}", check.task_name);
        if let Err(refused) = retries_of_attempts(*max_attempts) {
            found.add(
                CheckProblemCode::ValueOutOfBound,
                &owner,
                &refused.to_string(),
            );
        }
        if codes.is_empty() {
            found.add(
                CheckProblemCode::RetryPolicyHasNoCodes,
                &owner,
                "the retry policy retries and names no code; use no retry for none",
            );
        }
        for code in repeated(codes.iter()) {
            found.add(
                CheckProblemCode::RetryCodeNamedTwice,
                &owner,
                &format!("`{}` is in the retry codes twice", retry_code_text(code)),
            );
        }
        for code in codes {
            not_declared_problem(found, &owner, check, code);
        }
        crash_without_loss_codes_problem(found, &owner, codes);
        maybe_outcome_problem(found, &owner, codes);
    }
}

/// `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`: a retry policy that names
/// `UNHANDLED_MAYBE_OUTCOME`. The forgotten Maybe may be the Maybe of an
/// unkeyed call, and a retry could write twice.
fn maybe_outcome_problem(found: &mut Found, owner: &str, codes: &[RetryCodeDeclaration]) {
    let named = RetryCodeDeclaration::BuiltIn(BuiltInCode::UnhandledMaybeOutcome);
    if codes.contains(&named) {
        found.add(
            CheckProblemCode::RetryOnUnhandledMaybeOutcome,
            owner,
            "`UNHANDLED_MAYBE_OUTCOME` is in the retry codes; a forgotten Maybe outcome may \
             be the Maybe of an unkeyed call, and a retry could write twice",
        );
    }
}

fn not_declared_problem(
    found: &mut Found,
    owner: &str,
    check: &TaskCheckDeclaration,
    code: &RetryCodeDeclaration,
) {
    let detail = match code {
        RetryCodeDeclaration::BuiltIn(built_in) if !built_in.is_retryable_by_policy() => {
            format!(
                "`{}` is a built-in code that a retry never names",
                built_in.as_str()
            )
        }
        RetryCodeDeclaration::Declared(text) if !check.declared_error_codes.contains(text) => {
            format!("`{text}` is not an error code that the task declares")
        }
        RetryCodeDeclaration::BuiltIn(_) | RetryCodeDeclaration::Declared(_) => return,
    };
    found.add(CheckProblemCode::RetryCodeNotDeclaredByTask, owner, &detail);
}

fn crash_without_loss_codes_problem(
    found: &mut Found,
    owner: &str,
    codes: &[RetryCodeDeclaration],
) {
    let names = |wanted: BuiltInCode| codes.contains(&RetryCodeDeclaration::BuiltIn(wanted));
    let missing: Vec<&str> = PROCESS_LOSS_CODES
        .iter()
        .filter(|loss| !names(**loss))
        .map(|loss| loss.as_str())
        .collect();
    if names(BuiltInCode::AttemptCrashedItsChildProcess) && !missing.is_empty() {
        found.add(
            CheckProblemCode::CertainCrashRetryWithoutLossCodes,
            owner,
            &format!(
                "the policy retries a crash of the child process and does not name {}",
                missing.join(", ")
            ),
        );
    }
}
