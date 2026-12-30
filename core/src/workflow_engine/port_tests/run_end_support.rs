//! Helpers of the run end tests: the durable workflow spec, signal sends,
//! step reads, a wake-up pump of one workflow, a claim of a task attempt that
//! does not begin it, and a refusal of every end write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_task_run_inputs, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimWakeUpsRequest, ClaimedAttempt,
    SkippedTaskNameIds, TaskRunInputKey,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::{
    StepFailureCode, StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome,
    WorkflowStepRecord,
};
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, WorkflowSpecConfig};
use crate::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendError,
    SignalSendRequest, SignalSender,
};
use crate::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_model::core::declarations::WorkflowForm;

/// A durable function workflow of version 1 with no signal and no limit.
pub(crate) fn durable_spec(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// Sends one signal of `name` with no match key and answers what the send answers.
pub(crate) async fn send_test_signal(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    payload: &[u8],
) -> Result<SignalSendAnswer, SignalSendError> {
    let request = SignalSendRequest {
        target: crate::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: name.to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await
}

/// The step of `node_id`; panics when the step is not found.
pub(crate) async fn step_of(h: &GraphTestHarness, run: Uuid, node_id: &str) -> WorkflowStepRecord {
    match h
        .read_step(run, &StepSelector::ByNodeId(node_id.to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step,
        other @ (WorkflowStepReadOutcome::StepNotRecordedYet
        | WorkflowStepReadOutcome::StepNotInGraph
        | WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun
        | WorkflowStepReadOutcome::GraphNotBuiltYet
        | WorkflowStepReadOutcome::Absent(_)) => {
            panic!("expected the step {node_id}, got {other:?}")
        }
    }
}

/// The error code of a failed step outcome, or `None` for any other outcome.
pub(crate) fn failed_code(step: &WorkflowStepRecord) -> Option<&str> {
    match &step.outcome {
        Some(WorkflowStepOutcomeRead::Failed { code, .. }) => Some(code.as_str()),
        Some(WorkflowStepOutcomeRead::SystemFailure { code, .. }) => Some(match code {
            StepFailureCode::BuiltIn(built_in) => built_in.as_str(),
            StepFailureCode::Workflow(cause) => cause.as_str(),
        }),
        Some(
            WorkflowStepOutcomeRead::Succeeded { .. }
            | WorkflowStepOutcomeRead::SignalConsumed { .. }
            | WorkflowStepOutcomeRead::Cancelled { .. }
            | WorkflowStepOutcomeRead::DeadlinePassed { .. }
            | WorkflowStepOutcomeRead::EndJoinNotMet { .. }
            | WorkflowStepOutcomeRead::EndJoinNotMetErased(_)
            | WorkflowStepOutcomeRead::NodeSkipped { .. }
            | WorkflowStepOutcomeRead::ChildStepKeptRunning { .. },
        )
        | None => None,
    }
}

/// Begins the next due wake-up of a run of `workflow`; `None` when none is due.
pub(crate) async fn try_begin_wake_up_of(
    h: &GraphTestHarness,
    workflow: &str,
) -> Option<BegunWakeUp> {
    let versions: Vec<i32> = h
        .ids
        .workflow_versions
        .iter()
        .filter(|((name, _), _)| name == workflow)
        .map(|(_, id)| *id)
        .collect();
    let routes = h
        .all_wake_up_routes()
        .into_iter()
        .filter(|route| versions.contains(&route.workflow_version_id))
        .collect();
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes,
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim the wake-up")
        .claimed
        .into_iter()
        .next()?;
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin the wake-up")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => Some(begun),
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

/// Runs the next due wake-up of a graph run of `workflow`; `None` when none is due.
pub(crate) async fn pump_graph_of(
    h: &GraphTestHarness,
    workflow: &str,
) -> Option<GraphWakeUpOutcome> {
    let begun = try_begin_wake_up_of(h, workflow).await?;
    Some(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
        .await
        .expect("the graph wake-up"),
    )
}

/// Runs the due wake-ups of `workflow` until none is due.
pub(crate) async fn pump_graph_until_idle(h: &GraphTestHarness, workflow: &str) -> usize {
    let mut pumped = 0;
    while pump_graph_of(h, workflow).await.is_some() {
        pumped += 1;
    }
    pumped
}

/// Claims one task attempt and leaves it claimed (state 2).
pub(crate) async fn claim_without_begin(h: &GraphTestHarness) -> ClaimedAttempt {
    let request = ClaimAttemptsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_attempt_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        lease: std::time::Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim the attempt")
        .claimed
        .into_iter()
        .next()
        .expect("one claimable attempt")
}

/// What the begin of a claimed attempt answers.
pub(crate) async fn begin_claimed(
    h: &GraphTestHarness,
    attempt: &ClaimedAttempt,
) -> BeginAttemptOutcome {
    let inputs = read_task_run_inputs(
        &h.pool,
        StatementLog::Off,
        &[TaskRunInputKey::of_claimed(attempt)],
    )
    .await
    .expect("read the task run input");
    let input = inputs
        .found
        .get(&attempt.task_run_id)
        .expect("the claimed attempt has its task run");
    let item = BeginAttemptItem::from_claimed(attempt, input.deadline_scope);
    let result = begin_attempt_batch(
        &h.pool,
        StatementLog::Off,
        h.ids.worker_id,
        &[item],
        crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin the attempt");
    result
        .outcomes
        .get(&attempt.task_run_id)
        .cloned()
        .expect("an outcome of the attempt")
}

/// The queue entry of a task run: its state, due time and claim count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueueEntryFacts {
    pub(crate) state: i16,
    pub(crate) due_at: DateTime<Utc>,
    pub(crate) claims: i16,
}

/// The queue entry of `task_run_id`, or `None` when the task run has no entry.
pub(crate) async fn queue_entry_of(
    h: &GraphTestHarness,
    task_run_id: Uuid,
) -> Option<QueueEntryFacts> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT state, due_at, claims FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the queue entry")
        .map(|row| QueueEntryFacts {
            state: row.get("state"),
            due_at: row.get("due_at"),
            claims: row.get("claims"),
        })
}

/// From here each insert of a task run end or of a superseded attempt fails
/// as the loser of a deadlock does: with a cause that may clear.
pub(crate) async fn refuse_end_writes(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            "CREATE FUNCTION perennial.test_refuse_end_write() RETURNS trigger \
             LANGUAGE plpgsql AS $body$ \
             BEGIN \
                 RAISE EXCEPTION 'a test refuses the end write' USING ERRCODE = '40P01'; \
             END $body$; \
             CREATE TRIGGER test_refuse_end BEFORE INSERT ON perennial.perennial_task_run_ends \
                 FOR EACH ROW EXECUTE FUNCTION perennial.test_refuse_end_write(); \
             CREATE TRIGGER test_refuse_superseded_attempt \
                 BEFORE INSERT ON perennial.perennial_task_run_superseded_attempts \
                 FOR EACH ROW EXECUTE FUNCTION perennial.test_refuse_end_write()",
        )
        .await
        .expect("install the refusal of the end writes");
}
