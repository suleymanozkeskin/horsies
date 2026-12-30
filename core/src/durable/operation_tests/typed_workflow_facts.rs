//! The facts that API v9 exposes in a workflow run read and a step read, read
//! back from real runs: the typed cause of a failed run, the cases of a step
//! outcome, the record time of a step, the quarantine, the end request and the
//! key text of a run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::workflow_world::{durable_turn, raises, run_id, world, yields};
use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use crate::durable_test_support::run_end::send_test_signal;
use perennial_core_model::catalog::{
    CancelCause, EndingTaskPolicy, QuarantineReason, RunEndKind, WorkflowRunState,
    WorkflowRunStateCode,
};
use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;
use perennial_core_model::core::value_codec::{
    CodecContext, CodecRole, CodecRoot, ValueCodec, CODEC_HEADER_CUSTOM,
};
use perennial_core_model::refusal::{RefusalKind, RegisteredName};
use perennial_core_operations::operations::reads::answers::ReplyAnswer;
use perennial_core_operations::operations::reads::paging::PageAsked;
use perennial_core_operations::operations::reads::reply::WaitReply;
use perennial_core_operations::operations::reads::state::ReadWorkflowState;
use perennial_core_operations::operations::reads::steps::{ReadStep, ReadSteps};
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{
    connect_app, connect_plain, refusal_of, run, ErasableCodec,
};
use perennial_core_operations::operations::reads::workflow_wait::WaitWorkflowRun;
use perennial_core_operations::operations::wire::families::reads::{
    MaxWait, PageSize, StepAddress, StepDefinition,
};
use perennial_core_operations::operations::wire::run::encode_answer;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::public_state::{PublicStepOutcome, PublicWorkflowRunEnd};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::reads::RunKeyText;
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_step_error_envelope,
};
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{request_end, EndRequestCommand};

fn state_of(id: Uuid) -> ReadWorkflowState {
    ReadWorkflowState {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    }
}

/// A graph whose end join waits for `after_both`, which skips when `req_fail`
/// fails.
async fn failed_graph() -> (GraphTestHarness, Uuid) {
    failed_graph_on(GraphTestHarness::default_harness().await).await
}

/// The graph of `failed_graph`, run to its end on the harness `h`.
async fn failed_graph_on(mut h: GraphTestHarness) -> (GraphTestHarness, Uuid) {
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("BOOM", "required node failed")
    });
    h.on_task("t.c", |_| TaskHandlerOutcome::ok_json(&json!("never")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "req_fail", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_fail",
                    GraphTaskNodeSpec::new("t.c"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let id = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 30).await;
    (h, id)
}

#[tokio::test]
async fn an_unmet_end_join_reads_back_the_nodes_that_did_not_complete_and_their_count() {
    let (h, id) = failed_graph().await;
    let on = connect_plain(h.db.url()).await;
    let detail = run(&on, state_of(id)).await.expect("the failed run");
    assert_eq!(detail.run.state, WorkflowRunState::Failed);
    let ended_at = detail.run.ended_at.expect("ended_at");
    assert_eq!(
        detail.end,
        Some(PublicWorkflowRunEnd::EndJoinNotMet {
            not_completed: vec!["after_fail".to_owned()],
            total: 1,
            ended_at,
        })
    );
    h.teardown().await;
}

/// Rewrites an `EndJoinNotMet` error envelope's payload so its detail bytes are
/// codec-encoded under `root` and therefore erase when `codec` erases its key.
fn encode_end_join_envelope_with_codec(raw: &[u8], codec: &ErasableCodec, root: Uuid) -> Vec<u8> {
    let env = decode_step_error_envelope(raw).expect("stored error envelope");
    let plain_data = env.data_stored.expect("end join detail stored");
    let ctx = CodecContext::new(CodecRole::ErrorData, CodecRoot::workflow_run(root));
    let mut encoded = vec![CODEC_HEADER_CUSTOM];
    encoded.extend_from_slice(&codec.encode(&plain_data[1..], &ctx));
    encode_step_error_envelope(&env.code, env.message.as_deref(), Some(&encoded))
}

/// A parent graph whose child workflow ends with an unmet end join.
async fn parent_with_end_join_failed_child() -> (GraphTestHarness, Uuid, Uuid) {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("BOOM", "required node failed")
    });
    h.on_task("t.c", |_| TaskHandlerOutcome::ok_json(&json!("never")));
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "req_fail", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_fail",
                    GraphTaskNodeSpec::new("t.c"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "sub",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let parent_id = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let child_id: Uuid = client
        .query_one(
            "SELECT child_workflow_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&parent_id],
        )
        .await
        .expect("child step row")
        .get(0);
    (h, parent_id, child_id)
}

async fn store_codec_encoded_end_join(
    db_url: &str,
    parent_id: Uuid,
    child_id: Uuid,
    codec: &ErasableCodec,
) {
    let client = perennial_core_store::test_support::connect(db_url).await;
    let child_raw: Vec<u8> = client
        .query_one(
            "SELECT result_or_error FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&child_id],
        )
        .await
        .expect("child result_or_error")
        .get(0);
    let encoded_child = encode_end_join_envelope_with_codec(&child_raw, codec, parent_id);
    client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET result_or_error = $2 WHERE id = $1",
            &[&child_id, &encoded_child],
        )
        .await
        .expect("store codec-encoded child end-join detail");
    let step_raw: Vec<u8> = client
        .query_one(
            "SELECT envelope FROM perennial.perennial_workflow_run_step_outcomes \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&parent_id],
        )
        .await
        .expect("parent step outcome envelope")
        .get(0);
    let encoded_step = encode_end_join_envelope_with_codec(&step_raw, codec, parent_id);
    client
        .execute(
            "UPDATE perennial.perennial_workflow_run_step_outcomes SET envelope = $2 \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&parent_id, &encoded_step],
        )
        .await
        .expect("store codec-encoded step end-join detail");
}

#[tokio::test]
async fn an_erased_end_join_detail_refuses_wait_and_step_with_value_erased_and_reads_typed_end_on_state(
) {
    let (h, parent_id, child_id) = parent_with_end_join_failed_child().await;
    let codec = ErasableCodec::new();
    store_codec_encoded_end_join(h.db.url(), parent_id, child_id, &codec).await;
    codec.erase();
    let on = connect_app(h.db.url(), codec).await;
    let state = run(&on, state_of(child_id))
        .await
        .expect("state read succeeds with erased end-join variant");
    assert!(matches!(
        state.end,
        Some(PublicWorkflowRunEnd::EndJoinNotMetErased { erased, .. })
            if erased.root == CodecRoot::workflow_run(parent_id)
    ));
    let wait_refusal = refusal_of(
        &on,
        WaitWorkflowRun {
            run: run_id(child_id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            max_wait: MaxWait(Duration::from_millis(500)),
        },
    )
    .await;
    assert_eq!(wait_refusal, RefusalKind::ValueErased);
    let step_refusal = refusal_of(
        &on,
        ReadStep {
            run: run_id(parent_id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            step: StepAddress::number(1),
            definition: StepDefinition::Workflow(
                RegisteredName::new("wf.child".to_owned()).expect("name"),
            ),
        },
    )
    .await;
    assert_eq!(step_refusal, RefusalKind::ValueErased);
    h.teardown().await;
}

#[tokio::test]
async fn the_steps_of_a_failed_graph_hold_no_fact_that_exists_only_in_the_database() {
    let (h, id) = failed_graph().await;
    let on = connect_plain(h.db.url()).await;
    let page = run(
        &on,
        ReadSteps {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            page: PageAsked {
                size: PageSize(10),
                after: None,
            },
        },
    )
    .await
    .expect("the steps");
    assert!(matches!(
        &page.items[0].outcome,
        Some(PublicStepOutcome::Failed { .. })
    ));
    let mut database_only = super::public_state_answers::WORKFLOW_DATABASE_ONLY_FACTS.to_vec();
    database_only.push("error_code_id");
    assert_eq!(
        super::public_state_answers::held_of(&encode_answer(&page).json, &database_only),
        Vec::<String>::new()
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_steps_of_a_failed_graph_read_back_their_typed_outcomes_and_end_kinds() {
    let (h, id) = failed_graph().await;
    let on = connect_plain(h.db.url()).await;
    let started_at = run(&on, state_of(id))
        .await
        .expect("the failed run")
        .run
        .started_at;
    let steps = run(
        &on,
        ReadSteps {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            page: PageAsked {
                size: PageSize(10),
                after: None,
            },
        },
    )
    .await
    .expect("the steps");
    let failed = &steps.items[0];
    assert_eq!(failed.node_id.as_deref(), Some("req_fail"));
    assert!(matches!(
        &failed.outcome,
        Some(PublicStepOutcome::Failed { code, .. }) if code == "BOOM"
    ));
    assert_eq!(failed.end, Some(RunEndKind::Failed));
    let skipped = &steps.items[1];
    assert_eq!(
        skipped.outcome,
        Some(PublicStepOutcome::NodeSkipped {
            node: "after_fail".to_owned()
        })
    );
    assert_eq!(skipped.end, None);
    for step in &steps.items {
        assert!(
            step.recorded_at >= started_at,
            "a step is recorded after its run started"
        );
        assert!(
            step.recorded_at <= step.ended_at.unwrap_or(step.recorded_at),
            "a step is recorded before it ends"
        );
    }
    h.teardown().await;
}

/// The record time of a step is on the clock of the engine, as its other times
/// are. On a test runtime whose clock was moved, a step that took the time of
/// the server would read as recorded before its run started.
#[tokio::test]
async fn the_record_time_of_a_step_is_on_the_clock_of_the_engine() {
    let h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    // Below the clock difference that a start accepts.
    h.advance_clock(MAX_CLIENT_CLOCK_SKEW_SECS - 100).await;
    let (h, id) = failed_graph_on(h).await;
    let on = connect_plain(h.db.url()).await;
    let started_at = run(&on, state_of(id))
        .await
        .expect("the failed run")
        .run
        .started_at;
    let steps = run(
        &on,
        ReadSteps {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            page: PageAsked {
                size: PageSize(10),
                after: None,
            },
        },
    )
    .await
    .expect("the steps");
    assert_eq!(steps.items.len(), 2);
    for step in &steps.items {
        assert!(
            step.recorded_at >= started_at,
            "step {:?} is recorded at {}, before the start of its run at {started_at}",
            step.node_id,
            step.recorded_at
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_cancelled_durable_run_reads_back_the_cause_of_its_end() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    assert_eq!(run(&on, state_of(id)).await.expect("open").end, None);
    h.command_applies(
        id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    durable_turn(&h, yields).await;
    let detail = run(&on, state_of(id)).await.expect("the cancelled run");
    assert_eq!(detail.run.end_kind, Some(RunEndKind::Cancelled));
    let ended_at = detail.run.ended_at.expect("ended_at");
    assert_eq!(
        detail.end,
        Some(PublicWorkflowRunEnd::Cancelled {
            cause: CancelCause::CancelledByOperator,
            ended_at,
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_quarantined_run_reads_back_its_quarantine_with_its_detail() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, raises).await;
    let detail = run(&on, state_of(id)).await.expect("the quarantined run");
    let quarantine = detail.run.quarantine.expect("a quarantine");
    assert_eq!(quarantine.reason, QuarantineReason::WorkflowCodeRaised);
    assert!(
        quarantine.detail.contains("raised"),
        "{}",
        quarantine.detail
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_end_request_reads_back_the_time_it_was_recorded() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    let before = run(&on, state_of(id)).await.expect("the run");
    assert_eq!(before.run.end_requested_at, None);
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &EndRequestCommand {
            target: WorkflowRunLocation {
                workflow_run_id: id,
                retention_class_id: h.workflow_class_id,
            },
            window: Duration::from_secs(3_600),
            command_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("a command id"),
            operator_reason: "typed read".to_owned(),
            issuer: EndRequestIssuer::Operator,
        },
    )
    .await
    .expect("the end request is recorded");
    let after = run(&on, state_of(id)).await.expect("the run");
    let requested_at = after.run.end_requested_at.expect("a request time");
    assert!(requested_at >= before.run.started_at);
    assert!(after.run.end_window_ends_at.expect("a window") > requested_at);
    h.teardown().await;
}

#[tokio::test]
async fn a_run_reads_back_the_text_of_its_idempotency_key() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let none = run(&on, state_of(id)).await.expect("the run");
    assert_eq!(none.run.idempotency_key, None);
    let mut stored = vec![perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN];
    stored.extend_from_slice(b"invoice-9");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET key_digest = $2, key_text = $3 \
             WHERE id = $1",
            &[&id, &Uuid::new_v4(), &stored],
        )
        .await
        .expect("store the key of the run");
    let keyed = run(&on, state_of(id)).await.expect("the keyed run");
    assert_eq!(
        keyed.run.idempotency_key,
        Some(RunKeyText::Decoded("invoice-9".to_owned()))
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_answer_gives_the_receiver_and_the_digest_that_a_reply_wait_needs() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let answer = send_test_signal(&h, id, "dur.w", "ask", b"1")
        .await
        .expect("the signal is accepted");
    let sent = answer.sent();
    assert_eq!(sent.receiver.workflow_run_id, id);
    assert_eq!(sent.receiver.retention_class_id, h.workflow_class_id);
    let waited = run(
        &on,
        WaitReply {
            sent,
            max_wait: MaxWait(Duration::from_millis(200)),
        },
    )
    .await
    .expect("the reply wait");
    assert_eq!(
        waited,
        ReplyAnswer::TimedOut {
            receiver_state: WorkflowRunStateCode::Active
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn graph_build_context_carries_typed_origin_and_root_origin_for_parent_and_child() {
    use perennial_core_model::refusal::{RunId, WorkflowRunId};
    use perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin;
    use std::sync::{Arc, Mutex};

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    let seen = Arc::new(Mutex::new(Vec::<(
        String,
        WorkflowRunOrigin,
        WorkflowRunOrigin,
    )>::new()));
    let seen_parent = Arc::clone(&seen);
    let seen_child = Arc::clone(&seen);
    h.register_builder("wf.child", 1, move |ctx| {
        seen_child.lock().expect("lock").push((
            "child".to_owned(),
            ctx.origin.clone(),
            ctx.root_origin.clone(),
        ));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "a",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, move |ctx| {
        seen_parent.lock().expect("lock").push((
            "parent".to_owned(),
            ctx.origin.clone(),
            ctx.root_origin.clone(),
        ));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "sub",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let parent_id = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let recorded = seen.lock().expect("lock").clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0],
        (
            "parent".to_owned(),
            WorkflowRunOrigin::SentByCaller,
            WorkflowRunOrigin::SentByCaller,
        )
    );
    assert_eq!(
        recorded[1],
        (
            "child".to_owned(),
            WorkflowRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(parent_id)),
                step: Some(1),
            },
            WorkflowRunOrigin::SentByCaller,
        )
    );
    h.teardown().await;
}
