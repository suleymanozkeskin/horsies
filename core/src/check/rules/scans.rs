//! The static rules about what the body of a durable function calls: each call
//! is in the lists of its version, each inline step is one that the seat of the
//! wake-up can run, and the body has the form that its execution mode needs.
//! They read the [`DurableBodyScan`] that the client gives.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use super::DefinitionsUnderCheck;
use crate::broker::registries::{ExecutionMode, WaitTarget};
use crate::check::declared::{DeclaredTask, DeclaredWorkflowVersion};
use crate::check::{
    BodyKind, CheckProblemCode, DurableBodyScan, ProblemLocation, ScannedCall, WakeUpTimeLimit,
    CHECK_INPUT_LIST_MAXIMUM,
};

/// Why a body does not fit the execution mode of its definition, or none when
/// it fits. Pure.
pub(super) fn body_kind_mismatch(mode: ExecutionMode, kind: BodyKind) -> Option<&'static str> {
    match (mode, kind) {
        (ExecutionMode::SharedAsync, BodyKind::Blocking) => {
            Some("a shared async definition needs an async body")
        }
        (ExecutionMode::SharedThread, BodyKind::Async) => {
            Some("a shared thread definition needs a blocking body")
        }
        (ExecutionMode::Isolated, _)
        | (ExecutionMode::SharedAsync, BodyKind::Async)
        | (ExecutionMode::SharedThread, BodyKind::Blocking) => None,
    }
}

/// Whether a wake-up on a seat of `seat` can run a step of a task of `task`
/// inline: the seat gives at least the isolation that the task declares, and
/// in a shared mode, the same runtime. Pure.
fn inline_step_allowed(seat: ExecutionMode, task: ExecutionMode) -> bool {
    match (seat, task) {
        (ExecutionMode::Isolated, ExecutionMode::SharedAsync | ExecutionMode::SharedThread)
        | (ExecutionMode::SharedAsync, ExecutionMode::SharedAsync)
        | (ExecutionMode::SharedThread, ExecutionMode::SharedThread) => true,
        (
            ExecutionMode::Isolated | ExecutionMode::SharedAsync | ExecutionMode::SharedThread,
            ExecutionMode::Isolated,
        )
        | (ExecutionMode::SharedAsync, ExecutionMode::SharedThread)
        | (ExecutionMode::SharedThread, ExecutionMode::SharedAsync) => false,
    }
}

/// The problems of every scan.
pub(crate) fn scan_problems(input: &DefinitionsUnderCheck<'_>, found: &mut Found) {
    for scan in input.body_scans {
        let owner = format!("workflow {} version {}", scan.workflow_name, scan.version);
        let version = input
            .definitions
            .workflow_versions
            .iter()
            .find(|candidate| {
                candidate.workflow_name == scan.workflow_name && candidate.version == scan.version
            });
        let Some(version) = version else {
            found.add(
                CheckProblemCode::DefinitionReferencedNotListed,
                &owner,
                "the client scanned a body for a workflow version that the definitions do not list",
                input.definitions.site.location(),
            );
            continue;
        };
        let list_location = input.definitions.site.location();
        list_size_problems(found, &owner, scan, list_location.clone());
        call_problems(found, &owner, scan, version);
        if let Some(detail) = body_kind_mismatch(version.execution_mode, scan.body_kind) {
            found.add(
                CheckProblemCode::ExecutionModeBodyKindMismatch,
                &owner,
                detail,
                version.site.location(),
            );
        }
        for call in &scan.inline_step_tasks {
            let WaitTarget::Task(name) = &call.target else {
                continue;
            };
            let declared = input
                .definitions
                .tasks
                .iter()
                .find(|task| &task.name == name);
            if let Some(task) = declared {
                inline_step_problems(found, &owner, version, task, call, input);
            }
        }
    }
}

fn list_size_problems(
    found: &mut Found,
    owner: &str,
    scan: &DurableBodyScan,
    location: ProblemLocation,
) {
    let lists = [
        ("step calls", scan.step_calls.len()),
        ("observed calls", scan.observed_calls.len()),
        ("sent calls", scan.sent_calls.len()),
        ("inline steps", scan.inline_step_tasks.len()),
    ];
    for (list, len) in lists {
        if len > CHECK_INPUT_LIST_MAXIMUM {
            found.add(
                CheckProblemCode::DefinitionListAboveMaximum,
                owner,
                &format!(
                    "the scan of `{list}` has {len} entries; the maximum is {CHECK_INPUT_LIST_MAXIMUM}"
                ),
                location.clone(),
            );
        }
    }
}

fn target_text(target: &WaitTarget) -> String {
    match target {
        WaitTarget::Task(name) => format!("task `{name}`"),
        WaitTarget::Workflow(name) => format!("workflow `{name}`"),
    }
}

fn missing_calls(
    found: &mut Found,
    code: CheckProblemCode,
    (owner, list_name): (&str, &str),
    (calls, listed): (&[ScannedCall], &[WaitTarget]),
) {
    for call in calls.iter().filter(|call| !listed.contains(&call.target)) {
        found.add(
            code,
            owner,
            &format!(
                "the body calls {}, and `{list_name}` of the version does not list it",
                target_text(&call.target)
            ),
            call.site.location(),
        );
    }
}

fn call_problems(
    found: &mut Found,
    owner: &str,
    scan: &DurableBodyScan,
    version: &DeclaredWorkflowVersion,
) {
    let mut steps: Vec<ScannedCall> = scan.step_calls.clone();
    steps.extend(scan.inline_step_tasks.iter().cloned());
    missing_calls(
        found,
        CheckProblemCode::StepCallNotInDefinitions,
        (owner, "step_definitions"),
        (&steps, &version.step_definitions),
    );
    missing_calls(
        found,
        CheckProblemCode::ObservedRunNotInDefinitions,
        (owner, "observed_definitions"),
        (&scan.observed_calls, version.observed_definitions()),
    );
    missing_calls(
        found,
        CheckProblemCode::SentRunNotInDefinitions,
        (owner, "sent_definitions"),
        (&scan.sent_calls, version.sent_definitions()),
    );
}

fn inline_step_problems(
    found: &mut Found,
    owner: &str,
    version: &DeclaredWorkflowVersion,
    task: &DeclaredTask,
    call: &ScannedCall,
    input: &DefinitionsUnderCheck<'_>,
) {
    let subject = format!("{owner} inline step {}", task.name);
    let location = call.site.location();
    if let Some(mode) = task.execution_mode() {
        if !inline_step_allowed(version.execution_mode, mode) {
            found.add(
                CheckProblemCode::InlineStepIsolationRefused,
                &subject,
                &format!(
                    "a wake-up of mode {:?} cannot run a task of mode {mode:?} inline",
                    version.execution_mode
                ),
                location.clone(),
            );
        }
    }
    if task.run_limit().is_some() {
        found.add(
            CheckProblemCode::InlineStepOfLimitedTask,
            &subject,
            "the task names a run limit, and an inline step cannot wait for a place",
            location.clone(),
        );
    }
    if !task.published_values.is_empty() {
        found.add(
            CheckProblemCode::InlineStepTaskPublishesValue,
            &subject,
            "the task publishes values, and an inline step cannot",
            location,
        );
    }
    timeout_problem(found, &subject, task, input.wake_up_time_limit);
}

/// `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT` for a task whose timeout
/// is not below the wake-up time limit of the worker. A timeout outside its
/// bound is the parse's problem, and is not compared.
fn timeout_problem(
    found: &mut Found,
    subject: &str,
    task: &DeclaredTask,
    wake_up_time_limit: WakeUpTimeLimit,
) {
    let WakeUpTimeLimit::OfWorker(limit) = wake_up_time_limit else {
        return;
    };
    let timeout = super::parse_task::timeout_inside_bound(task);
    if let Some(timeout) = timeout.filter(|timeout| *timeout >= limit) {
        found.add(
            CheckProblemCode::InlineStepTimeoutNotBelowWakeUpTimeLimit,
            subject,
            &format!("the task timeout {timeout:?} is not below the wake-up time limit {limit:?}"),
            task.site.location(),
        );
    }
}
