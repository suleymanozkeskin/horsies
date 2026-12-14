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

use super::support::{connect_plain, run};
use super::workflow_world::{durable_turn, raises, run_id, world, yields};
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::{WorkflowRunFailureCause, WorkflowRunLocation};
use crate::catalog::{
    CancelCause, EndingTaskPolicy, QuarantineReason, RunEndKind, WorkflowRunState,
    WorkflowRunStateCode,
};
use crate::core::history::reads::RunKeyText;
use crate::operations::reads::paging::PageAsked;
use crate::operations::reads::public_state::PublicStepOutcome;
use crate::operations::reads::*;
use crate::operations::wire::families::reads::{MaxWait, PageSize};
use crate::operations::wire::run::encode_answer;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::hooks::end_cause::ResolvedEndCause;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::send_test_signal;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};
use crate::workflow_engine::signals::{request_end, EndRequestCommand, EndRequestIssuer};

fn state_of(id: Uuid) -> ReadWorkflowState {
    ReadWorkflowState {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
    }
}

/// A graph whose end join waits for `after_both`, which skips when `req_fail`
/// fails.
async fn failed_graph() -> (GraphTestHarness, Uuid) {
    let mut h = GraphTestHarness::default_harness().await;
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
    let failure = detail.failure.expect("a failure");
    assert_eq!(
        failure.cause,
        WorkflowRunFailureCause::EndJoinNotMet {
            not_completed: vec!["after_fail".to_owned()],
            total: 1,
        }
    );
    assert_eq!(detail.end_cause, Some(ResolvedEndCause::StoredError));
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

#[tokio::test]
async fn a_cancelled_durable_run_reads_back_the_cause_of_its_end() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    assert_eq!(run(&on, state_of(id)).await.expect("open").end_cause, None);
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
    assert_eq!(
        detail.end_cause,
        Some(ResolvedEndCause::Cancel(CancelCause::CancelledByOperator))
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
            command_id: crate::core::history::identity::uuid7::mint_workflow_id()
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
    let mut stored = vec![crate::core::value_codec::CODEC_HEADER_PLAIN];
    stored.extend_from_slice(b"invoice-9");
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .execute(
            "UPDATE horsies.horsies_workflow_runs SET key_digest = $2, key_text = $3 \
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
