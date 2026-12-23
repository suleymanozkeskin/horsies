//! Live PostgreSQL tests of the input that a host receives for a hook run (the
//! begin of a hook task run's attempt, each wake-up of a hook workflow run;
//! a subject that is itself a hook run with its own input text), of the
//! maximum on end hook target rows, and of a hook target whose run limit is
//! keyed by an input field.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::target_ids::{
    resolve_end_hook_targets, EndHookDeclarationRefusal, HookTargetCache, ResolveEndHooksError,
    HOOK_TARGET_ROWS_MAXIMUM,
};
use super::tests::{
    begin_durable, durable_body, harness, harness_config, hooked_step_body, one_task_graph,
    run_one_task_graph, run_state_and_reason, step_count, task_target, workflow_target, BodyFuture,
};
use crate::broker::claims::{ClaimAttemptsRequest, SkippedTaskNameIds};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{ExecutionMode, HookTargetSpec, RegistrationError, WorkflowForm};
use crate::catalog::QuarantineReason;
use crate::core::value_codec::ValueCodec;
use crate::worker::claim_pass::{
    run_claim_and_begin_pass, BeginRoom, ClaimPassScope, PreparedBegunAttempt, RegisteredTaskBodies,
};
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTaskRequest,
    DurableTurnOutcome,
};
use crate::workflow_engine::graph_runtime::GraphTaskNodeSpec;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};

pub(super) type Inputs = Arc<Mutex<Vec<Vec<u8>>>>;

/// Claims and begins the due attempts of `t.hook` through the worker's claim
/// pass, which builds each attempt's input with `codec`.
pub(super) async fn begin_hook_attempts(
    h: &GraphTestHarness,
    codec: Option<&dyn ValueCodec>,
) -> Vec<PreparedBegunAttempt> {
    let request = ClaimAttemptsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_attempt_routes(),
        limit: crate::broker::claims::ClaimLimit::from_constant(16),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let bodies =
        RegisteredTaskBodies::from_ids([(h.ids.task_names["t.hook"], ExecutionMode::SharedAsync)]);
    run_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec,
            begin_room: BeginRoom::unbounded(),
            held_claims: &crate::worker::held_claims::HeldClaims::default(),
        },
        crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("claim pass")
    .ready_to_dispatch
}

pub(super) fn parsed(text: &[u8]) -> serde_json::Value {
    serde_json::from_slice(text).expect("the input is one JSON text")
}

/// The plain JSON of the stored input of task run `id`.
async fn task_input(h: &GraphTestHarness, id: Uuid) -> serde_json::Value {
    let client = crate::test_support::connect(h.db.url()).await;
    let stored: Vec<u8> = client
        .query_one(
            "SELECT input FROM horsies.horsies_task_runs WHERE id = $1",
            &[&id],
        )
        .await
        .expect("task run")
        .get(0);
    parsed(&stored[1..])
}

fn recording_body(sink: Inputs) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            sink.lock().expect("inputs").push(ctx.input().to_vec());
            let _value = ctx
                .run_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"0".to_vec()))
        })
    }
}

#[tokio::test]
async fn the_begin_of_a_run_hook_task_run_gives_its_host_the_run_end_as_the_end_hook_input_text() {
    let h = harness().await;
    let run = h.start_graph("dur.with_hooks", 1, br#"{"n":1}"#).await;
    let begun = begin_durable(&h).await;
    let body = durable_body(|_ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"42".to_vec())) })
    });
    let _ended = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    assert_eq!(begun_attempts[0].origin, 6);
    let text = parsed(
        begun_attempts[0]
            .decoded_input
            .as_deref()
            .expect("an input"),
    );
    assert_eq!(text["end_hook_input"], 2);
    assert_eq!(text["subject"], "RUN_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["workflow_name"], "dur.with_hooks");
    assert_eq!(text["workflow_version"], 1);
    assert_eq!(text["input"], serde_json::json!({"n": 1}));
    assert_eq!(text["end_kind"], "COMPLETED");
    assert_eq!(text["end_cause"], serde_json::json!({"kind": "NONE"}));
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 42})
    );
    assert_eq!(
        text["end_request"],
        serde_json::json!({"kind": "NOT_REQUESTED"})
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_begin_of_a_step_hook_task_run_gives_its_host_the_step_end_as_the_end_hook_input_text()
{
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![task_target("t.hook", None)];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    assert_eq!(begun_attempts[0].origin, 5);
    let step_task = running.claimed.task_run_id;
    let text = parsed(
        begun_attempts[0]
            .decoded_input
            .as_deref()
            .expect("an input"),
    );
    assert_eq!(text["subject"], "STEP_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["step_seq"], 1);
    assert_eq!(text["step_state"], "SUCCEEDED");
    assert_eq!(text["end_cause"], serde_json::json!({"kind": "NONE"}));
    assert_eq!(
        text["work"],
        serde_json::json!({
            "kind": "TASK_RUN", "id": step_task.to_string(), "superseded_attempts": 0
        })
    );
    assert_eq!(text["input"], task_input(&h, step_task).await);
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 5})
    );
    assert!(text["ended_at"].is_string(), "the step's end time");
    h.teardown().await;
}

#[tokio::test]
async fn the_build_of_a_run_hook_workflow_run_gives_its_builder_the_run_end_as_the_end_hook_input_text(
) {
    let mut h = harness().await;
    let inputs: Inputs = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&inputs);
    h.register_builder("wf.hooked", 1, move |ctx| {
        let plain = ctx.plain_input.clone().expect("a readable input");
        sink.lock().expect("inputs").push(plain);
        Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
    });
    let run = h.start_graph("wf.with_hooks", 1, br#"{"order":3}"#).await;
    run_one_task_graph(&h).await;
    let _built = h.pump_one_wake_up(None).await.expect("hook build wake-up");
    let seen = inputs.lock().expect("inputs").clone();
    assert_eq!(seen.len(), 1, "one build");
    let text = parsed(&seen[0]);
    assert_eq!(text["subject"], "RUN_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["workflow_name"], "wf.with_hooks");
    assert_eq!(text["input"], serde_json::json!({"order": 3}));
    assert_eq!(text["end_kind"], "COMPLETED");
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 7}),
        "the graph run's output, the value of its output node"
    );
    h.teardown().await;
}

#[tokio::test]
async fn each_wake_up_of_a_step_hook_workflow_run_gives_its_body_the_step_end_as_the_end_hook_input_text(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![workflow_target("dur.main")];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"8".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    let inputs: Inputs = Arc::new(Mutex::new(Vec::new()));
    let options = DurableRunOptions::for_test_url(h.db.url());
    let first = begin_durable(&h).await;
    let body = recording_body(Arc::clone(&inputs));
    let _suspended = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &first,
        &options,
        body,
    )
    .await
    .expect("first wake-up");
    let hook_step = h
        .claim_and_begin_one_task()
        .await
        .expect("the hook run's step");
    h.finish_running_attempt(
        &hook_step,
        TaskHandlerOutcome::Completed(b"1".to_vec()),
        None,
    )
    .await;
    let second = begin_durable(&h).await;
    let body = recording_body(Arc::clone(&inputs));
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &second,
        &options,
        body,
    )
    .await
    .expect("second wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{report:?}"
    );
    let seen = inputs.lock().expect("inputs").clone();
    assert_eq!(seen.len(), 2, "one input per wake-up");
    assert_eq!(seen[0], seen[1], "each wake-up resolves the same end");
    let text = parsed(&seen[0]);
    assert_eq!(text["subject"], "STEP_END");
    assert_eq!(text["run_id"], run.to_string());
    assert_eq!(text["step_state"], "SUCCEEDED");
    assert_eq!(
        text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 8})
    );
    h.teardown().await;
}

/// Fills `horsies_hook_targets` to [`HOOK_TARGET_ROWS_MAXIMUM`] rows: task
/// targets of `t.hook` with deadlines of 1, 2, ... microseconds.
async fn fill_hook_targets_to_the_maximum(h: &GraphTestHarness) {
    let client = crate::test_support::connect(h.db.url()).await;
    let task_name_id = h.ids.task_names["t.hook"];
    let _filled = client
        .execute(
            "INSERT INTO horsies.horsies_hook_targets ( \
                 hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, \
                 deadline_kind \
             ) \
             SELECT nextval('horsies.horsies_hook_target_id'), $1, NULL, g * interval '1 microsecond', \
                    1, 1 \
             FROM generate_series(1, $2::int8 - (SELECT count(*) FROM horsies.horsies_hook_targets)) g",
            &[&task_name_id, &HOOK_TARGET_ROWS_MAXIMUM],
        )
        .await
        .expect("fill the hook targets");
}

async fn hook_target_count(h: &GraphTestHarness) -> i64 {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one("SELECT count(*) FROM horsies.horsies_hook_targets", &[])
        .await
        .expect("count")
        .get(0)
}

async fn quarantine_detail(h: &GraphTestHarness, run: Uuid) -> Vec<u8> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT quarantine_detail FROM horsies.horsies_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run")
        .get(0)
}

fn holds(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

#[tokio::test]
async fn a_new_step_hook_target_past_the_maximum_quarantines_the_run_with_the_deploy_cause_and_writes_no_step(
) {
    let h = harness().await;
    fill_hook_targets_to_the_maximum(&h).await;
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    let known = task_target("t.hook", Some(Duration::from_micros(1)));
    let deadline = h.pool.caller_work_deadline();
    let found = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        std::slice::from_ref(&known),
        deadline,
    )
    .await;
    assert!(
        found.is_ok(),
        "a target that has its row resolves: {found:?}"
    );
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let new_target = task_target("t.hook", Some(Duration::from_secs(7 * 3600)));
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        hooked_step_body(vec![new_target]),
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepStartDeploymentProblem,
                ..
            }
        ),
        "{report:?}"
    );
    assert_eq!(run_state_and_reason(&h, run).await, (3, Some(14)));
    assert!(holds(
        &quarantine_detail(&h, run).await,
        "END_HOOK_TARGET_MAXIMUM_REACHED"
    ));
    assert_eq!(step_count(&h, run).await, 0, "no step is written");
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    h.teardown().await;
}

#[tokio::test]
async fn a_registration_whose_run_hook_target_would_pass_the_maximum_is_refused_with_its_check_problem_name(
) {
    let h = harness().await;
    fill_hook_targets_to_the_maximum(&h).await;
    let late = WorkflowSpecConfig::graph("wf.late")
        .with_run_hook(task_target("t.hook", Some(Duration::from_secs(5 * 3600))));
    let refused = h.register(harness_config().with_workflow(late)).await;
    let Err(error) = refused else {
        panic!("the registration is refused");
    };
    assert!(
        matches!(
            error,
            RegistrationError::EndHookTargetMaximumReached { rows }
                if rows == HOOK_TARGET_ROWS_MAXIMUM + 1
        ),
        "{error:?}"
    );
    assert!(error
        .to_string()
        .starts_with("END_HOOK_TARGET_MAXIMUM_REACHED"));
    assert_eq!(hook_target_count(&h).await, HOOK_TARGET_ROWS_MAXIMUM);
    h.teardown().await;
}

#[tokio::test]
async fn a_hook_target_whose_run_limit_is_keyed_by_an_input_field_is_refused_at_first_use_and_at_registration(
) {
    let h = harness().await;
    let deadline = h.pool.caller_work_deadline();
    let keyed = task_target("t.keyed", None);
    let first_use = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        std::slice::from_ref(&keyed),
        deadline,
    )
    .await;
    assert!(
        matches!(
            first_use,
            Err(ResolveEndHooksError::Refused(
                EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField { hook_index: 1, .. }
            ))
        ),
        "{first_use:?}"
    );
    let hooked = WorkflowSpecConfig::graph("wf.keyed_hook").with_run_hook(keyed);
    let registered = h.register(harness_config().with_workflow(hooked)).await;
    assert!(
        matches!(
            registered,
            Err(RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. })
        ),
        "{registered:?}"
    );
    h.teardown().await;
}

/// A durable function `name` with the run hooks `hooks`.
fn durable_with_run_hooks(name: &str, hooks: Vec<HookTargetSpec>) -> WorkflowSpecConfig {
    let mut spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    };
    for hook in hooks {
        spec = spec.with_run_hook(hook);
    }
    spec
}

/// A code that records its input and completes with `result`.
fn completes_recording(
    sink: Inputs,
    result: &'static [u8],
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            sink.lock().expect("inputs").push(ctx.input().to_vec());
            Ok(DurableBodyResult::Completed(result.to_vec()))
        })
    }
}

/// Runs the next due wake-up with a code that records its input and
/// completes with `result`: the run's id.
pub(super) async fn complete_recording(
    h: &GraphTestHarness,
    sink: &Inputs,
    result: &'static [u8],
) -> Uuid {
    let begun = begin_durable(h).await;
    let body = completes_recording(Arc::clone(sink), result);
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{report:?}"
    );
    begun.workflow_run_id
}

/// Runs the next due wake-up with a code that starts a new segment with
/// `carry`: the run's id.
async fn start_new_segment(h: &GraphTestHarness, carry: &'static [u8]) -> Uuid {
    let begun = begin_durable(h).await;
    let body = durable_body(|ctx| {
        Box::pin(async move { ctx.new_segment(carry.to_vec(), None) }) as BodyFuture<'_>
    });
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::NewSegment { new_segment: 2, .. }
        ),
        "{report:?}"
    );
    begun.workflow_run_id
}

/// The second segment of a hook workflow run gets the carry that the first
/// one returned. A task hook of that run gets the same carry as the input of
/// its subject: a worker that cannot read it stops its claim loop.
#[tokio::test]
async fn a_new_segment_of_a_hook_workflow_run_gives_its_carry_to_the_body_and_to_the_hooks_of_the_run(
) {
    let cfg = harness_config()
        .with_workflow(durable_with_run_hooks(
            "dur.watched",
            vec![workflow_target("dur.audit")],
        ))
        .with_workflow(durable_with_run_hooks(
            "dur.audit",
            vec![task_target("t.hook", None)],
        ));
    let h = GraphTestHarness::new(cfg).await;
    let _watched = h.start_graph("dur.watched", 1, br#"{"n":1}"#).await;
    let inputs: Inputs = Arc::default();
    let _watched = complete_recording(&h, &inputs, b"7").await;

    let audit = start_new_segment(&h, br#"{"round":2}"#).await;
    let second = complete_recording(&h, &inputs, b"8").await;
    assert_eq!(second, audit, "the hook run goes on in its second segment");
    assert_eq!(
        parsed(&inputs.lock().expect("inputs")[1]),
        serde_json::json!({"round": 2}),
        "the body of the second segment gets the carry"
    );

    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    let task_text = parsed(
        begun_attempts[0]
            .decoded_input
            .as_deref()
            .expect("an input"),
    );
    assert_eq!(task_text["run_id"], audit.to_string());
    assert_eq!(task_text["input"], serde_json::json!({"round": 2}));
    h.teardown().await;
}

#[tokio::test]
async fn a_run_hook_of_a_hook_run_gives_its_task_and_workflow_targets_the_hook_runs_own_input_text_as_the_subjects_input(
) {
    let cfg = harness_config()
        .with_workflow(durable_with_run_hooks(
            "dur.chain_first",
            vec![workflow_target("dur.chain_middle")],
        ))
        .with_workflow(durable_with_run_hooks(
            "dur.chain_middle",
            vec![
                task_target("t.hook", None),
                workflow_target("dur.chain_last"),
            ],
        ))
        .with_workflow(durable_with_run_hooks("dur.chain_last", vec![]));
    let h = GraphTestHarness::new(cfg).await;
    let first = h.start_graph("dur.chain_first", 1, br#"{"n":1}"#).await;
    let inputs: Inputs = Arc::default();
    let _first = complete_recording(&h, &inputs, b"7").await;
    let middle = complete_recording(&h, &inputs, b"8").await;
    let middle_input = parsed(&inputs.lock().expect("inputs")[1]);
    assert_eq!(middle_input["run_id"], first.to_string());
    assert_eq!(middle_input["input"], serde_json::json!({"n": 1}));

    let begun_attempts = begin_hook_attempts(&h, None).await;
    assert_eq!(begun_attempts.len(), 1, "{begun_attempts:?}");
    let task_text = parsed(
        begun_attempts[0]
            .decoded_input
            .as_deref()
            .expect("an input"),
    );
    assert_eq!(task_text["subject"], "RUN_END");
    assert_eq!(task_text["run_id"], middle.to_string());
    assert_eq!(task_text["workflow_name"], "dur.chain_middle");
    assert_eq!(
        task_text["input"], middle_input,
        "the subject's input is the hook run's own input text"
    );
    assert_eq!(
        task_text["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 8})
    );

    let _last = complete_recording(&h, &inputs, b"9").await;
    let last_input = parsed(&inputs.lock().expect("inputs")[2]);
    assert_eq!(
        last_input, task_text,
        "the workflow target receives the same text"
    );
    h.teardown().await;
}
