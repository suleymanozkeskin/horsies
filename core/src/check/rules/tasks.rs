//! The static rules about what a task declares: its retry codes, and the
//! loss codes of a policy that retries a crash. They read the typed codes of
//! the [`DeclaredTask`] that the client gives, never the stored text of the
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
use crate::check::{
    CheckProblemCode, DefinitionSite, RetryCodeDeclaration, CHECK_INPUT_LIST_MAXIMUM,
};
use perennial_core_model::catalog::{BuiltInCode, PROCESS_LOSS_CODES};
use perennial_core_model::check_words::declared::{
    DeclaredDefinitions, DeclaredTask, DeclaredTaskRetry,
};

/// The text of a retry code, for a message. Pure.
fn retry_code_text(code: &RetryCodeDeclaration) -> &str {
    match code {
        RetryCodeDeclaration::BuiltIn(built_in) => built_in.as_str(),
        RetryCodeDeclaration::Declared(text) => text,
    }
}

/// `DEFINITION_LIST_ABOVE_MAXIMUM` for a list of retry codes above its bound.
fn list_size_problem(
    found: &mut Found,
    owner: &str,
    codes: &[RetryCodeDeclaration],
    site: &DefinitionSite,
) {
    if codes.len() > CHECK_INPUT_LIST_MAXIMUM {
        found.add(
            CheckProblemCode::DefinitionListAboveMaximum,
            owner,
            &format!(
                "`retry codes` has {} entries; the maximum is {CHECK_INPUT_LIST_MAXIMUM}",
                codes.len()
            ),
            site.location(),
        );
    }
}

/// `RETRY_POLICY_HAS_NO_CODES`, `RETRY_CODE_NAMED_TWICE`,
/// `RETRY_CODE_NOT_DECLARED_BY_TASK`, `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`,
/// `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES` and `DEFINITION_LIST_ABOVE_MAXIMUM`.
///
/// A policy that retries names at least one code (`Retry.none()` is the form
/// of no retry). The numbers of a policy are the parse's.
///
/// A retry code is named once. It is a retryable built-in code or an error
/// code that this task declares. A policy that retries the crash of the own
/// child process names every process loss code too.
pub(crate) fn retry_code_problems(defs: &DeclaredDefinitions, found: &mut Found) {
    for task in &defs.tasks {
        let DeclaredTaskRetry::RetryOn { codes, .. } = &task.retry else {
            continue;
        };
        let owner = format!("task {}", task.name);
        list_size_problem(found, &owner, codes, &defs.site);
        if codes.is_empty() {
            found.add(
                CheckProblemCode::RetryPolicyHasNoCodes,
                &owner,
                "the retry policy retries and names no code; use no retry for none",
                task.site.location(),
            );
        }
        for code in repeated(codes.iter()) {
            found.add(
                CheckProblemCode::RetryCodeNamedTwice,
                &owner,
                &format!("`{}` is in the retry codes twice", retry_code_text(code)),
                task.site.location(),
            );
        }
        for code in codes {
            not_declared_problem(found, &owner, task, code);
        }
        crash_without_loss_codes_problem(found, &owner, task, codes);
        maybe_outcome_problem(found, &owner, task, codes);
    }
}

/// `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`: a retry policy that names
/// `UNHANDLED_MAYBE_OUTCOME`. The forgotten Maybe may be the Maybe of an
/// unkeyed call, and a retry could write twice.
fn maybe_outcome_problem(
    found: &mut Found,
    owner: &str,
    task: &DeclaredTask,
    codes: &[RetryCodeDeclaration],
) {
    let named = RetryCodeDeclaration::BuiltIn(BuiltInCode::UnhandledMaybeOutcome);
    if codes.contains(&named) {
        found.add(
            CheckProblemCode::RetryOnUnhandledMaybeOutcome,
            owner,
            "`UNHANDLED_MAYBE_OUTCOME` is in the retry codes; a forgotten Maybe outcome may \
             be the Maybe of an unkeyed call, and a retry could write twice",
            task.site.location(),
        );
    }
}

fn not_declared_problem(
    found: &mut Found,
    owner: &str,
    task: &DeclaredTask,
    code: &RetryCodeDeclaration,
) {
    let detail = match code {
        RetryCodeDeclaration::BuiltIn(built_in) if !built_in.is_retryable_by_policy() => {
            format!(
                "`{}` is a built-in code that a retry never names",
                built_in.as_str()
            )
        }
        RetryCodeDeclaration::Declared(text) if !task.declares_error_code(text) => {
            format!("`{text}` is not an error code that the task declares")
        }
        RetryCodeDeclaration::BuiltIn(_) | RetryCodeDeclaration::Declared(_) => return,
    };
    found.add(
        CheckProblemCode::RetryCodeNotDeclaredByTask,
        owner,
        &detail,
        task.site.location(),
    );
}

fn crash_without_loss_codes_problem(
    found: &mut Found,
    owner: &str,
    task: &DeclaredTask,
    codes: &[RetryCodeDeclaration],
) {
    let names = |wanted: BuiltInCode| codes.contains(&RetryCodeDeclaration::BuiltIn(wanted));
    let missing: Vec<&str> = PROCESS_LOSS_CODES
        .iter()
        .filter(|loss| !names(**loss))
        .map(|loss| loss.as_str())
        .collect();
    // The blamed ends of a child process that the attempt ended alone: a crash,
    // and a memory limit that the child passed.
    let blamed_ends = [
        BuiltInCode::AttemptCrashedItsChildProcess,
        BuiltInCode::AttemptPassedChildMemoryLimit,
    ];
    let Some(retried) = blamed_ends.into_iter().find(|end| names(*end)) else {
        return;
    };
    if !missing.is_empty() {
        found.add(
            CheckProblemCode::CertainCrashRetryWithoutLossCodes,
            owner,
            &format!(
                "the policy retries `{}`, an end of a child process that the attempt caused alone, \
                 and does not name {}",
                retried.as_str(),
                missing.join(", ")
            ),
            task.site.location(),
        );
    }
}
