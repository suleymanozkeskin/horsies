//! The fixtures of the wire tests of the reads and the waits: a workflow world
//! with a client, the steps that make a task run publish, write output and
//! end, and the readers of a refusal record.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::client_core::tests::{checked_on, small_config};
use crate::client::operation_tests::wire_support::connect;
use crate::client::ClientCore;
use perennial_core_durable::durable::{DurableBodyResult, DurableContext};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::refusal::TaskRunId;
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::output_chunks::{
    append_output_chunk, AppendOutputChunkRequest, AppendOutputOutcome,
};
use perennial_core_store::broker::published_values::{publish_task_value, PublishTaskValueRequest};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};

/// A bound of a wait that the test means to pass: 100 ms, in microseconds.
/// A test connects its client first ([`connect`](crate::client::operation_tests::wire_support::connect)):
/// the bound of a wait call covers the connect too.
pub(super) const SHORT_WAIT_MICROS: i64 = 100_000;

/// A bound of a wait that no test reaches unless it means to: 20 s, in
/// microseconds.
pub(super) const LONG_WAIT_MICROS: i64 = 20_000_000;

/// A client on the database at `url`, with no worker.
fn client_on(url: &str) -> ClientCore {
    ClientCore::create(checked_on(
        small_config(url),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

/// The reply of the call `op` with `args` and no value bytes, on `client`.
pub(super) async fn call(client: &ClientCore, op: &str, args: Value) -> WireReply {
    let meta = serde_json::to_vec(&json!({ "op": op, "args": args })).expect("the metadata writes");
    let call = WireCall {
        meta,
        values: Vec::new(),
    };
    client.run_wire(call, CallForm::Async).await
}

/// The code and the argument of an `InvalidCall` refusal record.
pub(super) fn invalid_call_of(record: &Value) -> (String, String) {
    assert_eq!(record["class"], "InvalidCall", "{record}");
    let code = record["code"].as_str().expect("a code").to_owned();
    let field = record["field"].as_str().expect("a field").to_owned();
    (code, field)
}

/// The id of `run` as the wire writes it.
pub(super) fn id_text(run: Uuid) -> String {
    run.hyphenated().to_string()
}

/// A workflow database with the durable function `dur.w` (published values
/// `status` and `other`, signal `ask`) and the graph `wf.main` of three tasks
/// (`a` and `b`, then `c` after `a`), and a client on it.
pub(super) struct WorkflowWorld {
    pub(super) h: GraphTestHarness,
    pub(super) client: ClientCore,
}

impl WorkflowWorld {
    pub(super) async fn new() -> Self {
        let durable = WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph("dur.w")
        }
        .with_published_value("status")
        .with_published_value("other")
        .with_signal("ask", 4);
        let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await;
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
        let client = client_on(h.db.url());
        connect(&client).await;
        Self { h, client }
    }

    /// The reply of the call `op` with `args` on the client of the world.
    pub(super) async fn call(&self, op: &str, args: Value) -> WireReply {
        call(&self.client, op, args).await
    }

    /// A run of `wf.main` that ran to its end.
    pub(super) async fn ended_graph_run(&self) -> Uuid {
        let id = self.h.start_graph("wf.main", 1, b"{}").await;
        self.h.drive_until_quiescent(None, 20).await;
        id
    }

    /// Closes the client and drops the database.
    pub(super) async fn teardown(self) {
        let _closed = self.client.close().await;
        self.h.teardown().await;
    }

    /// Sends the signal `ask` to the run `id` of `dur.w` and gives the sent
    /// signal as a reply wait names it.
    pub(super) async fn send_ask(&self, id: Uuid) -> Value {
        let receiver = WorkflowRunLocation {
            workflow_run_id: id,
            retention_class_id: self.h.workflow_class_id,
        };
        let request = SignalSendRequest {
            target: receiver,
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    "dur.w".to_owned(),
                ),
            signal_name: "ask".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByKey("ask-1".to_owned()),
            request_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("an id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
        send_signal(&self.h.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("the signal is sent");
        json!({
            "receiver": {
                "workflow_run_id": id_text(id),
                "retention_class_id": self.h.workflow_class_id,
            },
            "dedup_digest": id_text(prepared.dedup_digest()),
        })
    }
}

/// A body that publishes `"one"` as `status`, then yields.
pub(super) fn publishes_one(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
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

/// The body of [`publishes_one`] at its next turn: the publish is in the record, and the body completes.
pub(super) fn publishes_one_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

/// Moves the waiting attempt of `run` to begun, and gives its claim
/// generation.
pub(super) async fn begin_attempt(fx: &TaskSendFixture, run: TaskRunId) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(run.uuid())
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("begin the attempt")
}

/// The fence of attempt 1 of `run` under the claim `generation`.
fn fence_of(fx: &TaskSendFixture, run: TaskRunId, generation: i64) -> AttemptFence {
    AttemptFence::new(run.uuid(), generation, fx.ids.worker_id, 1).expect("a fence")
}

/// Registers the published value `progress` for `plain_task`.
pub(super) async fn register_progress(fx: &TaskSendFixture) -> i32 {
    let task_name_id = fx.ids.task_names["plain_task"];
    sql::query_scalar(
        "INSERT INTO perennial.perennial_value_names (value_name_id, owner_kind, task_name_id, name) \
         VALUES ((SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names), \
                 1, $1, 'progress') \
         RETURNING value_name_id",
    )
    .bind(task_name_id)
    .fetch_one(&fx.pool)
    .await
    .expect("register the published value name")
}

/// Publishes `value` as the value `value_name_id` of `run` under the claim
/// `generation`.
pub(super) async fn publish(
    fx: &TaskSendFixture,
    (run, generation): (TaskRunId, i64),
    value_name_id: i32,
    value: &[u8],
) {
    publish_task_value(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &PublishTaskValueRequest {
            fence: fence_of(fx, run, generation),
            retention_class_id: fx.period_14d_class,
            value_name_id,
            value: value.to_vec(),
            codec_root: perennial_core_model::core::value_codec::CodecRoot::TaskRun(run),
            stored_value_limit: None,
        },
        None,
    )
    .await
    .expect("publish the value");
}

/// Writes `data` for `run` under the claim `generation` as its output chunk
/// `seq`, the next one of the attempt.
pub(super) async fn write_chunk(
    fx: &TaskSendFixture,
    (run, generation): (TaskRunId, i64),
    seq: i32,
    data: &[u8],
) {
    let written = append_output_chunk(
        &fx.core,
        StatementLog::Off,
        &AppendOutputChunkRequest {
            fence: fence_of(fx, run, generation),
            retention_class_id: fx.period_14d_class,
            data: data.to_vec(),
            codec_root: perennial_core_model::core::value_codec::CodecRoot::TaskRun(run),
            limit: perennial_core_model::core::task::OutputLimit::Unlimited,
        },
        None,
    )
    .await
    .expect("append the chunk");
    assert!(
        matches!(written, AppendOutputOutcome::Appended { seq: number, .. } if number == seq),
        "{written:?}"
    );
}

/// Ends the begun attempt of `run` as completed with the result `{}`.
pub(super) async fn end_completed(fx: &TaskSendFixture, run: TaskRunId, generation: i64) {
    let _ended_row = sql::query(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 1::smallint, \
             p_outcome => 1::smallint, p_worker_id => $3, p_claim_generation => $4, \
             p_attempt => 1::smallint, p_ended_how => 19::smallint, p_result => '\\x007b7d'::bytea)",
    )
    .bind(run.uuid())
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(generation)
    .fetch_one(&fx.pool)
    .await
    .expect("end the begun attempt");
}
