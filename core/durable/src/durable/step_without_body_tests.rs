//! A step call whose task has no body in the process of the wake-up, on real
//! wake-ups over the registered code of a host: the journal, then the
//! definitions, then the missing body answers. Each case runs for an inline
//! step and for a database step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use uuid::Uuid;

use super::database_step::{DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTx};
use super::hosted_step_tests::{
    app_with, count_rows, run_with, DATABASE_TASK, INLINE_TASK, SENT_TASK,
};
use super::step_without_body::InProcessStep;
use super::tests::{flaky_retry_options, DurableFixture};
use super::{
    CallInput, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableStepOutcome,
    DurableTaskBatch, DurableTaskBatchItem, DurableTaskRequest, DurableTurnOutcome,
    DurableWakeUpReport, InlineStepConfig, StepRetry,
};
use crate::host::{
    AppCode, DatabaseStepBody, DatabaseStepCall, DatabaseStepFuture, DurableBody,
    DurableBodyFuture, DurableContextHandle, InlineStepCall,
};
use perennial_core_model::catalog::{BuiltInCode, QuarantineReason};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks, TaskError};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::workflow_engine::call_candidates::CallCandidates;
use perennial_core_store::workflow_engine::quarantine::{
    CodePlace, DetailTarget, QuarantineDetail, StepDefinitionMiss,
};

/// A task that no definitions of the fixture name.
const UNKNOWN_TASK: &str = "work.unknown";

const FORMS: [InProcessStep; 2] = [InProcessStep::Inline, InProcessStep::Database];

const STEP_OUTPUT: &[u8] = b"{\"kept\":1}";

/// The delay of the one retry of a step of these tests.
const RETRY_DELAY_SECONDS: u32 = 60;

/// The task of the form `form` that the definitions of `dur.parent` list.
const fn listed_task_of(form: InProcessStep) -> &'static str {
    match form {
        InProcessStep::Inline => INLINE_TASK,
        InProcessStep::Database => DATABASE_TASK,
    }
}

/// How the registered bodies of a process end their first attempt.
#[derive(Debug, Clone, Copy)]
enum FirstAttempt {
    /// The attempt gives [`STEP_OUTPUT`].
    Succeeds,
    /// The attempt fails with the code `FLAKY`, which the step retries once.
    FailsForARetry,
}

/// The registered body of both step forms.
struct Registered(FirstAttempt);

impl AsyncTaskFn for Registered {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let end = match self.0 {
            FirstAttempt::Succeeds => {
                RawTaskResult::Ok(ResultBlocks::from_vec(STEP_OUTPUT.to_vec()))
            }
            FirstAttempt::FailsForARetry => RawTaskResult::Err(
                TaskError::custom("FLAKY", "the first attempt fails").expect("a custom code"),
            ),
        };
        Box::pin(std::future::ready(end))
    }
}

impl DatabaseStepBody for Registered {
    fn run<'a, 'tx>(
        &self,
        _tx: DatabaseStepTx<'a, 'tx>,
        _plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let end = match self.0 {
            FirstAttempt::Succeeds => Ok(STEP_OUTPUT.to_vec()),
            FirstAttempt::FailsForARetry => Err(DatabaseStepBodyError::Declared {
                error_code: "FLAKY".to_owned(),
                error_message: None,
                error_data: None,
            }),
        };
        Box::pin(std::future::ready(end))
    }
}

/// The code of a process that has a body for the listed task of each form.
fn code_with_bodies(first: FirstAttempt) -> Arc<AppCode> {
    let mut tasks = TaskRegistry::new();
    tasks
        .register(
            INLINE_TASK,
            RegisteredTask::Async {
                task: Arc::new(Registered(first)),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task registers");
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    let _replaced = steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("a name"),
        Arc::new(Registered(first)),
    );
    app_with(tasks, steps)
}

fn code_with_no_body() -> Arc<AppCode> {
    app_with(TaskRegistry::new(), BTreeMap::new())
}

/// Calls the step of `task` in the form `form`, with one retry.
async fn call_step(
    context: &DurableContextHandle,
    form: InProcessStep,
    task: &str,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let retry = StepRetry::from_stored_options(&flaky_retry_options(1, RETRY_DELAY_SECONDS));
    let (task_name, plain_input) = (task.to_owned(), b"{}".to_vec());
    match form {
        InProcessStep::Inline => {
            context
                .run_inline_step(InlineStepCall {
                    task_name,
                    plain_input: plain_input.into(),
                    config: InlineStepConfig {
                        retry,
                        ..InlineStepConfig::default()
                    },
                    end_hooks: Vec::new(),
                })
                .await
        }
        InProcessStep::Database => {
            context
                .run_database_step(DatabaseStepCall {
                    task_name,
                    plain_input: plain_input.into(),
                    config: DatabaseStepConfig {
                        retry,
                        ..DatabaseStepConfig::default()
                    },
                    end_hooks: Vec::new(),
                })
                .await
        }
    }
}

/// A body of three steps: a recorded time, the step of `task` in the form
/// `form`, whose output it checks, and a queued step that it waits for.
fn body_of(form: InProcessStep, task: &'static str) -> impl DurableBody {
    move |context: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _started_at = context.now().await?;
            let outcome = call_step(&context, form, task).await?;
            assert_eq!(outcome, DurableStepOutcome::Succeeded(STEP_OUTPUT.to_vec()));
            let _echoed = context
                .run_step(DurableTaskRequest::new(SENT_TASK, b"\"after\"".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(STEP_OUTPUT.to_vec()))
        })
    }
}

/// Calls the step of the listed task of `form` with an input above the stored
/// maximum.
async fn call_step_above_the_maximum(
    context: &DurableContextHandle,
    form: InProcessStep,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let task_name = listed_task_of(form).to_owned();
    let plain_input = CallInput::AboveStoredMaximum;
    let end_hooks = Vec::new();
    match form {
        InProcessStep::Inline => {
            let config = InlineStepConfig::default();
            context
                .run_inline_step(InlineStepCall {
                    task_name,
                    plain_input,
                    config,
                    end_hooks,
                })
                .await
        }
        InProcessStep::Database => {
            let config = DatabaseStepConfig::default();
            context
                .run_database_step(DatabaseStepCall {
                    task_name,
                    plain_input,
                    config,
                    end_hooks,
                })
                .await
        }
    }
}

/// An inline and a database step with an input above the stored maximum run no
/// body: they end failed, and the replay reads that end.
#[tokio::test]
async fn a_step_with_an_input_above_the_stored_maximum_runs_no_body_and_ends_failed() {
    let fx = DurableFixture::new().await;
    let code = code_with_bodies(FirstAttempt::Succeeds);
    for form in FORMS {
        let _run = fx.start_parent(b"{}").await;
        let body = move |context: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                let end = call_step_above_the_maximum(&context, form).await?;
                assert!(
                    matches!(
                        &end,
                        DurableStepOutcome::Failed { error_code, .. }
                            if error_code == BuiltInCode::StepInputRefused.as_str()
                    ),
                    "{form:?}: {end:?}"
                );
                let _echoed = context
                    .run_step(DurableTaskRequest::new(SENT_TASK, b"\"after\"".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(STEP_OUTPUT.to_vec()))
            })
        };
        for wake_up in ["the first wake-up", "the replay"] {
            let report = next_wake_up(&fx, &code, &body).await;
            assert!(
                !matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
                "{form:?} in {wake_up}: {:?}",
                report.outcome
            );
            if wake_up == "the first wake-up" {
                let _step_run = fx.complete_one_queued_task(b"\"echoed\"").await;
            }
        }
    }
}

/// Runs the next wake-up of the parent run over `code`.
async fn next_wake_up(
    fx: &DurableFixture,
    code: &Arc<AppCode>,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    run_with(fx, &begun, code, body).await
}

/// Takes `task` out of the `step_definitions` of `dur.parent`: the task stays
/// registered.
async fn unlist(fx: &DurableFixture, task: &str) {
    let removed = fx
        .db
        .client()
        .execute(
            "DELETE FROM perennial.perennial_workflow_version_waits \
             WHERE workflow_version_id = $1 AND edge_kind = 1 AND target_kind = 1 \
               AND target_id = ( \
                   SELECT task_name_id FROM perennial.perennial_task_names WHERE name = $2)",
            &[&fx.parent_vid, &task],
        )
        .await
        .expect("the edge of the task goes");
    assert_eq!(removed, 1, "{task} was a listed step");
}

async fn quarantine_detail_of(fx: &DurableFixture, run: Uuid) -> QuarantineDetail {
    let stored = fx.quarantine_text(run).await;
    QuarantineDetail::decode(stored.as_bytes())
        .unwrap_or_else(|refused| panic!("the detail {stored:?} reads: {refused}"))
}

/// The step rows of `run`, and the task runs of its steps.
async fn rows_of(fx: &DurableFixture, run: Uuid) -> (i64, i64) {
    let steps = format!(
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = '{run}'"
    );
    let task_runs = format!(
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = '{run}'"
    );
    (
        count_rows(fx, &steps).await,
        count_rows(fx, &task_runs).await,
    )
}

/// The rows of a run whose only written step is the recorded time.
const ONLY_THE_RECORDED_TIME: (i64, i64) = (1, 0);

/// A step on a task that the definitions do not list quarantines the run with
/// `STEP_NOT_IN_DEFINITIONS`: the detail has the number of the step, the task
/// and whether the task is registered. No row of the step is written.
#[tokio::test]
async fn a_step_on_a_task_outside_the_definitions_quarantines_the_run_before_it_is_written() {
    let fx = DurableFixture::new().await;
    for form in FORMS {
        unlist(&fx, listed_task_of(form)).await;
    }
    let code = code_with_no_body();
    for form in FORMS {
        for (task, miss) in [
            (UNKNOWN_TASK, StepDefinitionMiss::NotRegistered),
            (listed_task_of(form), StepDefinitionMiss::NotListed),
        ] {
            let case = format!("{form:?} on {task}");
            let run = fx.start_parent(b"{}").await;
            let report = next_wake_up(&fx, &code, &body_of(form, task)).await;
            assert!(
                matches!(
                    report.outcome,
                    DurableTurnOutcome::Quarantined {
                        reason: QuarantineReason::StepNotInDefinitions,
                        ..
                    }
                ),
                "{case}: {:?}",
                report.outcome
            );
            assert_eq!(
                quarantine_detail_of(&fx, run).await,
                QuarantineDetail::StepNotInDefinitions {
                    step_seq: 2,
                    target: DetailTarget::task(task),
                    miss,
                },
                "{case}"
            );
            assert_eq!(rows_of(&fx, run).await, ONLY_THE_RECORDED_TIME, "{case}");
        }
    }
}

/// A listed task with no body in this process quarantines the run with
/// `WORKFLOW_CODE_RAISED`, and the message names the task. No row of the step
/// is written.
#[tokio::test]
async fn a_listed_task_with_no_body_quarantines_the_run_with_the_name_of_the_task() {
    let fx = DurableFixture::new().await;
    let code = code_with_no_body();
    for form in FORMS {
        let task = listed_task_of(form);
        let run = fx.start_parent(b"{}").await;
        let report = next_wake_up(&fx, &code, &body_of(form, task)).await;
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
            "{form:?}: {:?}",
            report.outcome
        );
        let detail = quarantine_detail_of(&fx, run).await;
        let QuarantineDetail::WorkflowCodeRaised { place, message } = &detail else {
            panic!("{form:?}: the code of the run has no body, got {detail:?}");
        };
        assert_eq!(*place, CodePlace::DurableFunctionBody, "{form:?}");
        let expected = format!("no registered body for the step task {task}");
        assert!(message.as_str().starts_with(&expected), "{message:?}");
        assert_eq!(rows_of(&fx, run).await, ONLY_THE_RECORDED_TIME, "{form:?}");
    }
}

/// A step with a recorded outcome needs no body: a process that has none for
/// its task replays the outcome and runs the body of the run to its end.
#[tokio::test]
async fn a_recorded_step_replays_in_a_process_that_has_no_body_for_its_task() {
    let fx = DurableFixture::new().await;
    let with_bodies = code_with_bodies(FirstAttempt::Succeeds);
    let with_no_body = code_with_no_body();
    for form in FORMS {
        let body = body_of(form, listed_task_of(form));
        let run = fx.start_parent(b"{}").await;
        let first = next_wake_up(&fx, &with_bodies, &body).await;
        assert!(
            matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
            "{form:?}: {:?}",
            first.outcome
        );
        let _step_run = fx.complete_one_queued_task(b"\"echoed\"").await;

        let second = next_wake_up(&fx, &with_no_body, &body).await;
        assert!(
            matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
            "{form:?}: {:?} {}",
            second.outcome,
            fx.quarantine_text(run).await
        );
    }
}

/// A started step whose retry is due needs its body: a process that has none
/// quarantines the run, and the step keeps its one attempt.
#[tokio::test]
async fn a_step_with_a_due_retry_needs_its_body() {
    let fx = DurableFixture::new().await;
    let with_bodies = code_with_bodies(FirstAttempt::FailsForARetry);
    let with_no_body = code_with_no_body();
    for form in FORMS {
        let body = body_of(form, listed_task_of(form));
        let run = fx.start_parent(b"{}").await;
        let first = next_wake_up(&fx, &with_bodies, &body).await;
        assert!(
            matches!(
                first.outcome,
                DurableTurnOutcome::Suspend {
                    next_due_at: Some(_),
                    ..
                }
            ),
            "{form:?}: {:?}",
            first.outcome
        );
        let until_due = format!(
            "SELECT perennial.perennial_test_clock_advance(interval '{} seconds')",
            RETRY_DELAY_SECONDS + 1
        );
        fx.db
            .client()
            .batch_execute(&until_due)
            .await
            .expect("the retry is due");

        let second = next_wake_up(&fx, &with_no_body, &body).await;
        assert!(
            matches!(
                second.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            ),
            "{form:?}: {:?}",
            second.outcome
        );
        assert_eq!(
            rows_of(&fx, run).await,
            (2, 1),
            "{form:?}: the time, the step"
        );
    }
}

/// The six calls that start a step or a child.
#[derive(Debug, Clone, Copy)]
enum StartingCall {
    RunStep,
    StartStep,
    StartSteps,
    RunInlineStep,
    RunDatabaseStep,
    StartChild,
}

const STARTING_CALLS: [StartingCall; 6] = [
    StartingCall::RunStep,
    StartingCall::StartStep,
    StartingCall::StartSteps,
    StartingCall::RunInlineStep,
    StartingCall::RunDatabaseStep,
    StartingCall::StartChild,
];

/// A child of `dur.parent` that its definitions list.
const LISTED_CHILD: &str = "dur.child";

impl StartingCall {
    /// The definition that the call starts.
    const fn picked(self) -> &'static str {
        match self {
            Self::RunStep | Self::StartStep | Self::StartSteps => SENT_TASK,
            Self::RunInlineStep => INLINE_TASK,
            Self::RunDatabaseStep => DATABASE_TASK,
            Self::StartChild => LISTED_CHILD,
        }
    }

    fn target(self) -> DetailTarget {
        match self {
            Self::StartChild => DetailTarget::workflow(self.picked()),
            Self::RunStep
            | Self::StartStep
            | Self::StartSteps
            | Self::RunInlineStep
            | Self::RunDatabaseStep => DetailTarget::task(self.picked()),
        }
    }

    async fn make(
        self,
        context: &DurableContextHandle,
        candidates: CallCandidates,
    ) -> Result<(), DurableBodyError> {
        let input = b"\"x\"".to_vec();
        let task = || DurableTaskRequest {
            candidates: candidates.clone(),
            ..DurableTaskRequest::new(self.picked(), input.clone())
        };
        match self {
            Self::RunStep => context.run_step(task()).await.map(drop),
            Self::StartStep => context.start_step(task()).await.map(drop),
            Self::StartSteps => context
                .start_steps(DurableTaskBatch {
                    task_name: self.picked().to_owned(),
                    items: vec![DurableTaskBatchItem {
                        plain_input: input.into(),
                        priority_override: None,
                        limit_key_json: None,
                        end_hooks: Vec::new(),
                        deadline: None,
                    }],
                    items_after: 0,
                    candidates,
                })
                .await
                .map(drop),
            Self::RunInlineStep => context
                .run_inline_step(InlineStepCall {
                    task_name: self.picked().to_owned(),
                    plain_input: input.into(),
                    config: InlineStepConfig {
                        candidates,
                        ..InlineStepConfig::default()
                    },
                    end_hooks: Vec::new(),
                })
                .await
                .map(drop),
            Self::RunDatabaseStep => context
                .run_database_step(DatabaseStepCall {
                    task_name: self.picked().to_owned(),
                    plain_input: input.into(),
                    config: DatabaseStepConfig {
                        candidates,
                        ..DatabaseStepConfig::default()
                    },
                    end_hooks: Vec::new(),
                })
                .await
                .map(drop),
            Self::StartChild => context
                .start_child(DurableChildRequest {
                    candidates,
                    ..DurableChildRequest::new(self.picked(), input)
                })
                .await
                .map(drop),
        }
    }
}

/// A call whose own list does not name the picked definition quarantines the
/// run, also when the version lists the definition. No row of the step is
/// written.
#[tokio::test]
async fn a_pick_outside_the_list_of_its_call_quarantines_the_run_before_the_step_is_written() {
    let fx = DurableFixture::new().await;
    let code = code_with_bodies(FirstAttempt::Succeeds);
    for call in STARTING_CALLS {
        let run = fx.start_parent(b"{}").await;
        let body = move |context: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                let _started_at = context.now().await?;
                let others = CallCandidates::Among(vec!["another.name".to_owned()]);
                call.make(&context, others).await?;
                Ok(DurableBodyResult::Completed(STEP_OUTPUT.to_vec()))
            })
        };
        let report = next_wake_up(&fx, &code, &body).await;
        assert!(
            matches!(
                report.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::StepNotInDefinitions,
                    ..
                }
            ),
            "{call:?}: {:?}",
            report.outcome
        );
        assert_eq!(
            quarantine_detail_of(&fx, run).await,
            QuarantineDetail::StepNotInDefinitions {
                step_seq: 2,
                target: call.target(),
                miss: StepDefinitionMiss::NotInCallCandidates,
            },
            "{call:?}"
        );
        assert_eq!(rows_of(&fx, run).await, ONLY_THE_RECORDED_TIME, "{call:?}");
    }
}

/// A call whose own list names the picked definition starts it.
#[tokio::test]
async fn a_pick_from_the_list_of_its_call_starts() {
    let fx = DurableFixture::new().await;
    let code = code_with_bodies(FirstAttempt::Succeeds);
    for call in STARTING_CALLS {
        let run = fx.start_parent(b"{}").await;
        let body = move |context: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                let _started_at = context.now().await?;
                let names = vec!["another.name".to_owned(), call.picked().to_owned()];
                call.make(&context, CallCandidates::Among(names)).await?;
                Ok(DurableBodyResult::Completed(STEP_OUTPUT.to_vec()))
            })
        };
        let report = next_wake_up(&fx, &code, &body).await;
        assert!(
            !matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
            "{call:?}: {:?}",
            report.outcome
        );
        assert_eq!(rows_of(&fx, run).await.0, 2, "{call:?}");
    }
}
