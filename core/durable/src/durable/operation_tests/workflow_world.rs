//! The workflow fixtures of the database tests of the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use serde_json::json;
use uuid::Uuid;

use crate::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::refusal::{RegisteredName, WorkflowRunId};
use perennial_core_operations::operations::reads::ExpectedDefinition;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

use perennial_core_operations::operations::reads::tests::support::connect_plain;

/// A harness with the durable function `dur.w` in the versions 1, 2 and 3
/// (published values `status` and `other`, signal `ask`) and the graph
/// `wf.main` of three tasks: `a` and `b`, then `c` after `a`.
pub(super) async fn world() -> (GraphTestHarness, Connected) {
    let durable = |version: i16| {
        WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            version,
            ..WorkflowSpecConfig::graph("dur.w")
        }
        .with_published_value("status")
        .with_published_value("other")
        .with_signal("ask", 4)
    };
    let definitions = [1, 2, 3]
        .into_iter()
        .fold(HarnessConfig::default(), |config, version| {
            config.with_workflow(durable(version))
        });
    let mut h = GraphTestHarness::new(definitions).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!({"a": 1})));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!({"b": 1})));
    h.on_task("t.c", |_| TaskHandlerOutcome::ok_json(&json!({"c": 1})));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "c",
                    GraphTaskNodeSpec::new("t.c"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(
                Some(3),
                vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(2),
                    GraphEdge::succeeded(3),
                ],
            ),
        })
    });
    let on = connect_plain(h.db.url()).await;
    (h, on)
}

/// The id of a workflow run, as the operations take it.
pub(super) fn run_id(id: Uuid) -> WorkflowRunId {
    WorkflowRunId::new(id)
}

/// A definition that a ref names.
pub(super) fn named(text: &str) -> ExpectedDefinition {
    ExpectedDefinition::Named(RegisteredName::new(text.to_owned()).expect("a name"))
}

/// A registered name.
pub(super) fn name_of(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

/// Runs the next wake-up of `dur.w` with `body`.
pub(super) async fn durable_turn<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let _report = h.durable_turn_of("dur.w", body).await;
}

/// Runs the next wake-up of `dur.w` with `body` and the codec `codec`.
pub(super) async fn durable_turn_with_codec<F>(
    h: &GraphTestHarness,
    codec: Arc<dyn perennial_core_model::core::value_codec::ValueCodec>,
    body: F,
) where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = h.begin_next_wake_up_of("dur.w").await;
    let options = DurableRunOptions {
        codec,
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
    .expect("the durable wake-up");
}

/// A body that yields.
pub(super) fn yields(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A body that publishes `"one"` as `status`, then yields.
pub(super) fn publishes_one(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// The body of [`publishes_one`] at its next turn: the publish is in the record, and the body completes.
pub(super) fn publishes_one_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

/// A body that publishes `"one"` and then `"two"` as `status`, then yields.
pub(super) fn publishes_two(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        ctx.publish("status", b"\"two\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// A body that completes with `"done"`.
pub(super) fn completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

/// A body that raises: the run is quarantined.
pub(super) fn raises(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Err(DurableBodyError::Quarantine(
            perennial_core_store::workflow_engine::quarantine::QuarantineDetail::code_raised(
                perennial_core_store::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
                "the code raises",
            ),
        ))
    })
}

/// Sends the owed notices of the database of `h`.
pub(super) async fn send_owed_notices(h: &GraphTestHarness) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT notices_sent FROM perennial.perennial_send_owed_notices(1000)",
            &[],
        )
        .await
        .expect("send the owed notices");
}
