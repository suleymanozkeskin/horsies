//! The relay's resolution of version 4 outbox rows: names on the Perennial
//! database, an unknown name as an apply refusal read with `call_answer`, and
//! the source or target of a rerun or signal read at the relay.

use std::sync::Arc;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::{
    call, call_in, client_with_definitions, client_with_definitions_and_codec, failed_task_run,
    key, outbox_definitions, slot, task, task_item, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use crate::client::ClientCore;
use perennial_core_db::db::CorePool;
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    failed_run, DURABLE,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::hooks_run_by_id::{
    failed_hook_run, hooked_harness,
};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::config::app_databases::{AppDatabaseName, AppDatabasesManifest};
use perennial_core_model::core::declarations::{
    test_durable_body, WorkflowForm, WorkflowVersionBody,
};
use perennial_core_model::core::defaults::{DEFAULT_STORED_VALUE_LIMIT_BYTES, RELAY_BATCH};
use perennial_core_model::core::value_codec::{
    CodecContext, ValueCodec, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN,
};
use perennial_core_model::events::HeldCallRefusalNotice;
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::{
    call_answer_outbox, ensure_app_outbox_schema, AppOutbox, AppliedCommandOutcome,
    CallAnswerOutcome, CallRefusedAtApply, DeferredCallRecord,
};
use perennial_core_store::broker::pools::{
    core_pool_of_one_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::feed::event::{FeedEvent, HeldCallDefinition};
use perennial_core_store::feed::support::pending_typed_events;
use perennial_core_store::history::identity::uuid7::{mint_task_id_at, mint_workflow_id};
use perennial_core_store::test_support::broken_rows::change_one_row;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::relay::{
    fetch_app_outbox_page, relay_app_outbox, PassPosition, RelayPassReport,
};

/// A codec that encodes plainly and reports every custom value as erased when
/// it decodes it.
struct NeverDecodesCodec;

impl ValueCodec for NeverDecodesCodec {
    fn encode(&self, plain: &[u8], _context: &CodecContext) -> Vec<u8> {
        plain.to_vec()
    }

    fn decode(&self, _stored: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

/// A codec that encodes plainly and decodes every custom value to `{}`.
struct EmptyObjectCodec;

impl ValueCodec for EmptyObjectCodec {
    fn encode(&self, plain: &[u8], _context: &CodecContext) -> Vec<u8> {
        plain.to_vec()
    }

    fn decode(&self, _stored: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(b"{}".to_vec())
    }
}

/// The refusal record that the wire `call_answer` of `record` answers.
/// Set in the process that
/// [`the_outbox_names_tests_run_in_a_process_of_their_own`] starts.
const OWN_PROCESS_ENV: &str = "PERENNIAL_TEST_OUTBOX_NAMES_OWN_PROCESS";

/// Whether this process is the one that
/// [`the_outbox_names_tests_run_in_a_process_of_their_own`] started. A test of
/// this module runs its calls there only, and returns at once elsewhere: a
/// client call refuses to run in a process that runs task bodies, and the
/// in-process child host tests of this test binary mark its process so (the
/// role belongs to the process).
fn in_own_process() -> bool {
    std::env::var_os(OWN_PROCESS_ENV).is_some()
}

/// Runs the tests of this module in a process of their own, where no child
/// host booted, and asserts that they passed. The started process names its
/// databases with a prefix of its own that the parent's does not begin (the
/// parent's without its last `_`, then `o_`), so neither process drops or
/// clones the other's template database.
#[test]
fn the_outbox_names_tests_run_in_a_process_of_their_own() {
    if in_own_process() {
        return;
    }
    let parent_prefix = perennial_core_store::test_support::database_name_prefix();
    let own_prefix = format!("{}o_", parent_prefix.trim_end_matches('_'));
    assert!(
        perennial_core_store::test_support::is_valid_prefix(&own_prefix),
        "the database prefix {own_prefix:?} of the own process is longer than a test prefix may be"
    );
    let run = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args(["worker::relay::outbox_names_tests::", "--test-threads=4"])
        .env(OWN_PROCESS_ENV, "1")
        .env(
            perennial_core_store::test_support::DATABASE_PREFIX_VARIABLE,
            &own_prefix,
        )
        .output()
        .expect("the test process runs");
    let report = String::from_utf8_lossy(&run.stdout);
    assert!(
        run.status.success(),
        "{:?}: {report}{}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    assert!(
        report.contains("test result: ok.") && report.contains(" passed; 0 failed"),
        "the outbox names tests did not run: {report}"
    );
}

async fn wire_answer_refusal(client: &ClientCore, record: &DeferredCallRecord) -> Value {
    let call_text = record.to_text().expect("the record writes");
    refused(call(client, "call_answer", json!({ "call": call_text }), &[]).await)
}

fn answer_client(url: &str, manifest: AppDatabasesManifest) -> ClientCore {
    client_with_definitions(url, manifest, outbox_definitions())
}

async fn overwrite_task_source_input(fixture: &TaskSendFixture, id: Uuid, input: Vec<u8>) {
    sql::query("UPDATE perennial.perennial_task_runs SET input = $2 WHERE id = $1")
        .bind(id)
        .bind(input)
        .execute(&fixture.pool)
        .await
        .expect("rewrite the task source input");
}

async fn overwrite_workflow_source_input(h: &GraphTestHarness, id: Uuid, input: Vec<u8>) {
    h.db.client()
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET input = $2 WHERE id = $1",
            &[&id, &input],
        )
        .await
        .expect("rewrite the workflow source input");
}

const APP_DATABASE: &str = "orders_app";
const UNREACHABLE_PERENNIAL: &str =
    "postgresql://postgres@127.0.0.1:1/perennial_unreachable_for_tests";

struct AppOutboxFixture {
    db: TestDatabase,
    pool: CorePool,
    outbox: AppOutbox,
    manifest: AppDatabasesManifest,
}

impl AppOutboxFixture {
    async fn new() -> Self {
        let db = TestDatabase::create_empty().await;
        let pool = session_core_pool_for_test_url(db.url(), 4);
        let name = AppDatabaseName::parse(APP_DATABASE).expect("a database name");
        let outbox = AppOutbox::in_public_schema_without_notice(name);
        ensure_app_outbox_schema(&pool, &outbox, StatementLog::Off)
            .await
            .expect("install the outbox");
        let manifest: AppDatabasesManifest = serde_json::from_value(json!({
            APP_DATABASE: {
                "kind": "SEPARATE",
                "database_url": db.url(),
                "schema": "public",
                "relay_wake": { "kind": "POLL", "every_micros": 100_000 },
            },
        }))
        .expect("the manifest reads");
        Self {
            db,
            pool,
            outbox,
            manifest,
        }
    }

    async fn call_wire(
        &self,
        client: &crate::client::ClientCore,
        op: &str,
        call: Value,
        values: &[u8],
    ) -> (DeferredCallRecord, Value) {
        let args = json!({
            "database": { "kind": "app", "name": APP_DATABASE },
            "call": call,
        });
        let mut caller = TestCallerTransaction::begin(self.db.url()).await;
        let (answer, _) = answered(call_in(client, op, args, values, &mut caller).await);
        let text = answer["call"]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("a held call record: {answer}"));
        let record = DeferredCallRecord::parse(text).expect("the call record parses");
        caller.commit().await;
        (record, answer)
    }

    async fn row_count(&self) -> usize {
        fetch_app_outbox_page(
            &self.pool,
            &self.outbox,
            StatementLog::Off,
            PassPosition::Start,
            RELAY_BATCH,
        )
        .await
        .expect("read the outbox")
        .into_rows()
        .len()
    }

    async fn close(self) {
        self.pool.close();
        self.db.drop().await;
    }
}

fn durable_definitions() -> perennial_core_model::core::declarations::AppDefinitions {
    let mut defs = outbox_definitions();
    for workflow in &mut defs.workflows {
        workflow.name = DURABLE.to_owned();
        workflow.form = WorkflowForm::DurableFunction;
        workflow.signals = vec![
            perennial_core_model::core::declarations::SignalDeclaration {
                name: "approval".to_owned(),
                buffer_limit: 4,
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            },
        ];
    }
    for version in &mut defs.workflow_versions {
        version.workflow_name = DURABLE.to_owned();
        version.body = test_durable_body();
        version.signals = vec!["approval".to_owned()];
    }
    defs
}

fn durable_target() -> Value {
    json!({ "name": DURABLE, "version": 1, "form": { "kind": "durable_function" } })
}

#[tokio::test]
async fn a_names_form_outbox_send_of_an_unknown_task_is_refused_at_apply_and_read_with_call_answer()
{
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let mut defs = outbox_definitions();
    defs.tasks[0].name = "ghost_task".to_owned();
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let input = b"{\"ghost\":1}";
    let call = json!({
        "task": task("ghost_task"),
        "item": task_item(whole(input)),
    });
    let (record, answer) = app
        .call_wire(&client, "send_task_in_caller", call, input)
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    assert_eq!(app.row_count().await, 1, "the call wrote one outbox row");
    assert_eq!(
        call_answer_outbox(&fx.core, &app.pool, StatementLog::Off, &app.outbox, &record)
            .await
            .expect("call_answer before the relay"),
        CallAnswerOutcome::NotYetApplied,
        "the row is kept until its answer is recorded"
    );
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the row");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    assert_eq!(app.row_count().await, 0, "the row leaves after its answer");
    assert_eq!(
        call_answer_outbox(&fx.core, &app.pool, StatementLog::Off, &app.outbox, &record)
            .await
            .expect("call_answer after the relay"),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code: DeployCode::TaskNotRegistered,
        })
    );
    let refused: Vec<(HeldCallDefinition, HeldCallRefusalNotice)> =
        pending_typed_events(fx.pool.url())
            .await
            .into_iter()
            .filter_map(|event| match event {
                FeedEvent::HeldCallRefused(call) => Some((call.definition, call.refusal)),
                FeedEvent::TaskRun(_)
                | FeedEvent::WorkflowRun(_)
                | FeedEvent::ChildProcessIncident(_)
                | FeedEvent::ScheduleFireRefused(_)
                | FeedEvent::TaskPlacementChanged(_) => None,
            })
            .collect();
    assert_eq!(
        refused,
        vec![(
            HeldCallDefinition::NotRegistered {
                name: "ghost_task".to_owned()
            },
            HeldCallRefusalNotice::Deploy {
                code: DeployCode::TaskNotRegistered
            }
        )],
        "the event has the name that no registry row has"
    );
    app.close().await;
}

/// The stored options of the task of one send do not read. The send stays queued
/// with an error that names the task, and the relay applies the call behind it.
#[tokio::test]
async fn an_outbox_send_of_a_task_with_broken_options_stays_queued_and_the_next_call_applies() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let mut defs = outbox_definitions();
    let mut behind = defs.tasks[0].clone();
    behind.name = "shared_task".to_owned();
    defs.tasks.push(behind);
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let input = b"{}";
    for name in ["plain_task", "shared_task"] {
        let call = json!({ "task": task(name), "item": task_item(whole(input)) });
        let (_record, answer) = app
            .call_wire(&client, "send_task_in_caller", call, input)
            .await;
        assert_eq!(answer["kind"], "queued", "{answer}");
    }
    sql::query(
        "WITH broken AS ( \
             INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
             VALUES (9999, gen_random_uuid(), convert_to('no options', 'UTF8')) \
             RETURNING options_id \
         ) \
         UPDATE perennial.perennial_task_names SET options_id = (SELECT options_id FROM broken) \
         WHERE name = 'plain_task'",
    )
    .execute(&fx.pool)
    .await
    .expect("break the stored options of the task");

    let report = relay_pass(&fx.core, &app).await;

    assert_eq!(report.applied, 1, "the call behind the broken one applies");
    let [failure] = report.failed.as_slice() else {
        panic!("one send has broken options: {:?}", report.failed);
    };
    let text = failure.cause.to_string();
    assert!(
        text.starts_with("the options row of task \"plain_task\" does not decode"),
        "{text}"
    );
    assert_eq!(app.row_count().await, 1, "the broken send stays queued");
    app.close().await;
}

#[tokio::test]
async fn an_outbox_task_send_with_no_retention_takes_the_registered_task_class() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    sql::query(
        "UPDATE perennial.perennial_task_names SET retention_class_id = $1 WHERE name = 'plain_task'",
    )
    .bind(fx.period_30d_class)
    .execute(&fx.pool)
    .await
    .expect("set the registered task retention class");
    let input = b"{}";
    let mut item = task_item(whole(input));
    item["retention"] = Value::Null;
    let call = json!({ "task": task("plain_task"), "item": item });
    let (record, answer) = app
        .call_wire(&client, "send_task_in_caller", call, input)
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the task send");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let stored_class: i16 = sql::query_scalar(
        "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
    )
    .bind(record.command_id)
    .fetch_one(&fx.pool)
    .await
    .expect("read the task run retention class");
    assert_eq!(stored_class, fx.period_30d_class);
    app.close().await;
}

#[tokio::test]
async fn an_outbox_workflow_start_with_no_retention_takes_the_registered_version_class() {
    if !in_own_process() {
        return;
    }
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal("approval", 4);
    let class_30_below =
        perennial_core_model::core::declarations::RetentionKind::Period { days: 30 };
    let h = GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(durable)
            .with_workflow_class_below(class_30_below),
    )
    .await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        durable_definitions(),
    );
    let class_30: i16 =
        h.db.client()
            .query_one(
                "SELECT retention_class_id FROM perennial.perennial_retention_classes \
             WHERE family = 2 AND kind = 1 AND period_days = 30",
                &[],
            )
            .await
            .expect("read the 30-day workflow retention class")
            .get(0);
    h.db.client()
        .execute(
            "UPDATE perennial.perennial_workflow_versions v \
             SET retention_class_id = $1 \
             FROM perennial.perennial_workflows w \
             WHERE w.workflow_id = v.workflow_id AND w.name = $2 AND v.version = 1",
            &[&class_30, &DURABLE],
        )
        .await
        .expect("set the registered version retention class");
    let input = b"{}";
    let mut item = workflow_item(whole(input));
    item["retention"] = Value::Null;
    let start = json!({
        "workflow": durable_target(),
        "item": item,
    });
    let (record, answer) = app
        .call_wire(&client, "start_workflow_in_caller", start, input)
        .await;
    assert_eq!(answer["kind"], "app_outbox", "{answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the workflow start");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let stored_class: i16 =
        h.db.client()
            .query_one(
                "SELECT retention_class_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&record.command_id],
            )
            .await
            .expect("read the workflow run retention class")
            .get(0);
    assert_eq!(stored_class, class_30);
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn names_form_outbox_task_send_batch_and_rerun_resolve_names_and_apply() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let input = b"{\"n\":1}";
    let send = json!({
        "task": task("plain_task"),
        "item": task_item(whole(input)),
    });
    let (send_record, send_answer) = app
        .call_wire(&client, "send_task_in_caller", send, input)
        .await;
    assert_eq!(send_answer["kind"], "queued", "{send_answer}");
    assert_eq!(app.row_count().await, 1);

    let values = b"{}[]";
    let mut first = task_item(slot(0, 2));
    first["key"] = key("batch-key");
    let second = task_item(slot(2, 2));
    let batch = json!({
        "task": task("plain_task"),
        "items": [first, second],
    });
    let (batch_record, batch_answer) = app
        .call_wire(&client, "send_task_batch_in_caller", batch, values)
        .await;
    assert_eq!(batch_answer["kind"], "queued", "{batch_answer}");
    let batch_ids: Vec<Uuid> = batch_answer["runs"]
        .as_array()
        .expect("the pre-assigned runs")
        .iter()
        .map(|run| {
            run.as_str()
                .and_then(|text| text.parse().ok())
                .or_else(|| run["run"].as_str().and_then(|text| text.parse().ok()))
                .expect("a run id")
        })
        .collect();
    assert_eq!(batch_ids.len(), 2, "{batch_answer}");

    let source = failed_task_run(&fx).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "task": "plain_task",
    });
    let (rerun_record, rerun_answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", rerun, &[])
        .await;
    assert_eq!(rerun_answer["kind"], "queued", "{rerun_answer}");
    assert_eq!(app.row_count().await, 3);

    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the rows");
    assert_eq!((report.applied, report.refused.len()), (3, 0));
    assert_eq!(app.row_count().await, 0);
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &send_record
        )
        .await
        .expect("call_answer send"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
            task_run_id: send_record.command_id,
        })
    );
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &batch_record
        )
        .await
        .expect("call_answer batch"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
            item_count: 2,
            sent_count: 2,
            replayed_count: 0,
            items: vec![
                perennial_core_store::broker::outbox::BatchAppliedItem {
                    task_run_id: batch_ids[0],
                    replayed: false,
                },
                perennial_core_store::broker::outbox::BatchAppliedItem {
                    task_run_id: batch_ids[1],
                    replayed: false,
                },
            ],
        })
    );
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &rerun_record
        )
        .await
        .expect("call_answer rerun"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id: rerun_record.command_id,
            source_task_run_id: source,
            rerun_root_task_run_id: source,
        })
    );
    app.close().await;
}

#[tokio::test]
async fn names_form_outbox_start_signal_and_signal_or_start_resolve_names_and_apply() {
    if !in_own_process() {
        return;
    }
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal("approval", 4);
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        durable_definitions(),
    );
    let input = b"{}";
    let start = json!({
        "workflow": durable_target(),
        "item": workflow_item(whole(input)),
    });
    let (start_record, start_answer) = app
        .call_wire(&client, "start_workflow_in_caller", start, input)
        .await;
    assert_eq!(start_answer["kind"], "app_outbox", "{start_answer}");
    let started_id = start_record.command_id;
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the start");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert_eq!(
        call_answer_outbox(
            &h.pool,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &start_record
        )
        .await
        .expect("call_answer start"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: started_id,
        })
    );

    let payload = b"\"yes\"";
    let signal = json!({
        "run": started_id.to_string(),
        "workflow": DURABLE, "form": "DURABLE_FUNCTION",
        "signal": { "name": "approval", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    let (signal_record, signal_answer) = app
        .call_wire(&client, "signal_workflow_in_caller", signal, payload)
        .await;
    assert_eq!(signal_answer["kind"], "outboxed", "{signal_answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the signal");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let signal_state = call_answer_outbox(
        &h.pool,
        &app.pool,
        StatementLog::Off,
        &app.outbox,
        &signal_record,
    )
    .await
    .expect("call_answer signal");
    assert!(
        matches!(
            signal_state,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::SignalSent { .. })
        ),
        "{signal_state:?}"
    );

    let values = b"{}\"go\"";
    let mut sos_item = workflow_item(slot(0, 2));
    sos_item["key"] = key("sos-key");
    let sos = json!({
        "workflow": durable_target(),
        "item": sos_item,
        "signal": { "name": "approval", "payload": slot(2, 4), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    let (sos_record, sos_answer) = app
        .call_wire(&client, "signal_or_start_workflow_in_caller", sos, values)
        .await;
    assert_eq!(sos_answer["kind"], "app_outbox", "{sos_answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the signal-or-start");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let sos_state = call_answer_outbox(
        &h.pool,
        &app.pool,
        StatementLog::Off,
        &app.outbox,
        &sos_record,
    )
    .await
    .expect("call_answer signal-or-start");
    assert!(
        matches!(
            sos_state,
            CallAnswerOutcome::Applied(
                AppliedCommandOutcome::RunStartedWithSignal { .. }
                    | AppliedCommandOutcome::SignaledOpenRun { .. }
            )
        ),
        "{sos_state:?}"
    );
    app.close().await;
    h.teardown().await;
}

/// The key of a signal-or-start names a run whose row is gone. The call stays
/// queued with an error that names the run, and the relay applies the call behind
/// it.
#[tokio::test]
async fn an_outbox_signal_or_start_whose_key_names_a_lost_run_stays_queued_and_the_next_applies() {
    if !in_own_process() {
        return;
    }
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal("approval", 4);
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await;
    let app = AppOutboxFixture::new().await;
    let definitions = durable_definitions();
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), definitions);
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("one-key");
    let signal_or_start = json!({
        "workflow": durable_target(),
        "item": item,
        "signal": { "name": "approval", "payload": slot(2, 4), "match_key": { "declared": "NOT_TAKEN", "key": null } },
    });
    let operation = "signal_or_start_workflow_in_caller";
    let values = b"{}\"go\"";
    let (first, _answer) = app
        .call_wire(&client, operation, signal_or_start.clone(), values)
        .await;
    assert_eq!(relay_pass(&h.pool, &app).await.applied, 1);
    let lost = first.command_id;
    change_one_row(
        h.db.client(),
        "DELETE FROM perennial.perennial_workflow_runs WHERE id = $1",
        &[&lost],
    )
    .await;
    let (broken, _answer) = app
        .call_wire(&client, operation, signal_or_start, values)
        .await;
    let start = json!({ "workflow": durable_target(), "item": workflow_item(whole(b"{}")) });
    let _behind = app
        .call_wire(&client, "start_workflow_in_caller", start, b"{}")
        .await;

    let report = relay_pass(&h.pool, &app).await;

    assert_eq!(report.applied, 1, "the call behind the broken one applies");
    let [failure] = report.failed.as_slice() else {
        panic!("one key names a lost run: {:?}", report.failed);
    };
    assert_eq!(
        failure.cause.to_string(),
        format!(
            "workflow run {lost}, which the key of command {} names, has no row in \
             perennial_workflow_runs",
            broken.command_id
        )
    );
    assert_eq!(app.row_count().await, 1, "the broken call stays queued");
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn a_names_form_outbox_workflow_rerun_applies_with_the_one_connection_of_its_relay() {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_run(&h).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": durable_target(),
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    // A checkout of the pool of one waits 2 s at most.
    let one = core_pool_of_one_for_test_url(h.db.url(), 2);
    let report = relay_app_outbox(
        &one,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay applies the workflow rerun");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    one.close();
    assert_eq!(
        call_answer_outbox(&h.pool, &app.pool, StatementLog::Off, &app.outbox, &record)
            .await
            .expect("call_answer workflow rerun"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: record.command_id,
            rerun_of_workflow_run_id: source,
            rerun_root_workflow_run_id: source,
            form: WorkflowForm::DurableFunction,
        })
    );
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_outbox_task_rerun_of_an_erased_source_answers_apply_refused_run_value_unreadable() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let source = failed_task_run(&fx).await;
    overwrite_task_source_input(&fx, source, vec![CODEC_HEADER_CUSTOM, 0]).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "task": "plain_task",
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let erased = NeverDecodesCodec;
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased source");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(fx.pool.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &record).await;
    assert_eq!(refusal["class"], "ApplyRefused", "{refusal}");
    assert_eq!(
        refusal["cause"],
        json!({ "class": "Deploy", "code": "RUN_VALUE_UNREADABLE" }),
        "{refusal}"
    );
    app.close().await;
}

#[tokio::test]
async fn an_outbox_workflow_rerun_of_an_erased_source_answers_apply_refused_run_value_unreadable() {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_run(&h).await;
    overwrite_workflow_source_input(&h, source, vec![CODEC_HEADER_CUSTOM, 0]).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": durable_target(),
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    let erased = NeverDecodesCodec;
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased source");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(h.db.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &record).await;
    assert_eq!(refusal["class"], "ApplyRefused", "{refusal}");
    assert_eq!(
        refusal["cause"],
        json!({ "class": "Deploy", "code": "RUN_VALUE_UNREADABLE" }),
        "{refusal}"
    );
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_outbox_task_send_or_batch_whose_input_decode_is_erased_answers_value_erased() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions_and_codec(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
        Arc::new(NeverDecodesCodec),
    );
    let input = b"{\"a\":1}";
    let send = json!({
        "task": task("plain_task"),
        "item": task_item(whole(input)),
    });
    let (send_record, send_answer) = app
        .call_wire(&client, "send_task_in_caller", send, input)
        .await;
    assert_eq!(send_answer["kind"], "queued", "{send_answer}");
    let erased = NeverDecodesCodec;
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased send");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(fx.pool.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &send_record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("ValueErased"), Some("VALUE_ERASED")),
        "{refusal}"
    );

    let values = b"{}[]";
    let batch = json!({
        "task": task("plain_task"),
        "items": [task_item(slot(0, 2)), task_item(slot(2, 2))],
    });
    let (batch_record, batch_answer) = app
        .call_wire(&client, "send_task_batch_in_caller", batch, values)
        .await;
    assert_eq!(batch_answer["kind"], "queued", "{batch_answer}");
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased send batch");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let refusal = wire_answer_refusal(&answer_client, &batch_record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("ValueErased"), Some("VALUE_ERASED")),
        "{refusal}"
    );
    app.close().await;
}

#[tokio::test]
async fn an_outbox_start_or_batch_whose_input_decode_is_erased_answers_value_erased() {
    if !in_own_process() {
        return;
    }
    let h = GraphTestHarness::new(
        HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.app")),
    )
    .await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions_and_codec(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
        Arc::new(NeverDecodesCodec),
    );
    let target = json!({ "name": "wf.app", "version": 1, "form": { "kind": "graph" } });
    let input = b"{}";
    let start = json!({
        "workflow": target,
        "item": workflow_item(whole(input)),
    });
    let (start_record, start_answer) = app
        .call_wire(&client, "start_workflow_in_caller", start, input)
        .await;
    assert_eq!(start_answer["kind"], "app_outbox", "{start_answer}");
    let erased = NeverDecodesCodec;
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased start");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(h.db.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &start_record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("ValueErased"), Some("VALUE_ERASED")),
        "{refusal}"
    );

    let values = b"{}[]";
    let batch = json!({
        "workflow": target,
        "items": [workflow_item(slot(0, 2)), workflow_item(slot(2, 2))],
    });
    let (batch_record, batch_answer) = app
        .call_wire(&client, "start_workflow_batch_in_caller", batch, values)
        .await;
    assert_eq!(batch_answer["kind"], "app_outbox", "{batch_answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        Some(&erased),
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the erased start batch");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let refusal = wire_answer_refusal(&answer_client, &batch_record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("ValueErased"), Some("VALUE_ERASED")),
        "{refusal}"
    );
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_outbox_task_rerun_of_an_open_absent_source_answers_run_not_found() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let now = fx.db_now().await;
    let missing = mint_task_id_at(now.timestamp_millis()).expect("an id");
    let rerun = json!({
        "source": missing.to_string(),
        "reason": "again",
        "task": "plain_task",
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the absent source");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(fx.pool.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("RunNotFound"), Some("RUN_NOT_FOUND")),
        "{refusal}"
    );
    app.close().await;
}

#[tokio::test]
async fn an_outbox_workflow_rerun_of_an_open_absent_source_answers_run_not_found() {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let missing = mint_workflow_id().expect("an id");
    let rerun = json!({
        "source": missing.to_string(),
        "reason": "again",
        "workflow": durable_target(),
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the absent source");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(h.db.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &record).await;
    assert_eq!(
        (refusal["class"].as_str(), refusal["code"].as_str()),
        (Some("RunNotFound"), Some("RUN_NOT_FOUND")),
        "{refusal}"
    );
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_outbox_workflow_rerun_whose_source_input_a_relay_cannot_decode_waits_for_one_that_can()
{
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_run(&h).await;
    overwrite_workflow_source_input(&h, source, vec![CODEC_HEADER_CUSTOM, 0]).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": durable_target(),
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    let relay_with = |codec: Option<&'static dyn ValueCodec>| {
        relay_app_outbox(
            &h.pool,
            &app.pool,
            &app.outbox,
            StatementLog::Off,
            None,
            codec,
            RELAY_BATCH,
        )
    };
    let without_codec = relay_with(None).await.expect("a pass without the codec");
    assert_eq!((without_codec.applied, without_codec.refused.len()), (0, 0));
    let failed: Vec<Uuid> = without_codec
        .failed
        .iter()
        .map(|failure| failure.command_id)
        .collect();
    assert_eq!(failed, [record.command_id], "{without_codec:?}");
    assert_eq!(app.row_count().await, 1, "the rerun stays in the outbox");

    let with_codec = relay_with(Some(&EmptyObjectCodec))
        .await
        .expect("a pass with the codec");
    assert_eq!((with_codec.applied, with_codec.refused.len()), (1, 0));
    assert_eq!(app.row_count().await, 0);
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_outbox_workflow_rerun_whose_prepare_refuses_the_input_answers_apply_refused_deploy() {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_run(&h).await;
    let mut oversized = Vec::with_capacity(DEFAULT_STORED_VALUE_LIMIT_BYTES as usize + 2);
    oversized.push(CODEC_HEADER_PLAIN);
    oversized.extend(std::iter::repeat_n(
        b'a',
        DEFAULT_STORED_VALUE_LIMIT_BYTES as usize + 1,
    ));
    overwrite_workflow_source_input(&h, source, oversized).await;
    let rerun = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": durable_target(),
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the oversized input");
    assert_eq!((report.applied, report.refused.len()), (0, 1));
    let answer_client = answer_client(h.db.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&answer_client, &record).await;
    assert_eq!(refusal["class"], "ApplyRefused", "{refusal}");
    assert_eq!(
        refusal["cause"],
        json!({ "class": "Deploy", "code": "VALUE_OVER_REGISTERED_LIMIT" }),
        "{refusal}"
    );
    app.close().await;
    h.teardown().await;
}

/// One relay pass over the outbox of `app`, on the Perennial pool `perennial`.
async fn relay_pass(perennial: &CorePool, app: &AppOutboxFixture) -> RelayPassReport {
    relay_app_outbox(
        perennial,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("a relay pass")
}

#[tokio::test]
async fn an_outbox_task_rerun_that_names_another_task_is_refused_and_its_answer_names_the_task() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let mut defs = outbox_definitions();
    defs.tasks[0].name = "another_task".to_owned();
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_task_run(&fx).await;
    let call = json!({ "source": source.to_string(), "reason": "again", "task": "another_task" });
    let (record, answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", call, &[])
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let report = relay_pass(&fx.core, &app).await;
    assert_eq!((report.applied, report.refused.len()), (0, 1), "{report:?}");
    let reader = answer_client(fx.pool.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&reader, &record).await;
    assert_eq!(refusal["class"], "RunOfAnotherDefinition", "{refusal}");
    assert_eq!(refusal["found"]["name"], "plain_task", "{refusal}");
    app.close().await;
}

#[tokio::test]
async fn an_outbox_workflow_rerun_that_names_another_workflow_is_refused_and_its_answer_names_the_workflow(
) {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let source = failed_run(&h).await;
    let call = json!({
        "source": source.to_string(),
        "reason": "again",
        "workflow": { "name": "wf.app", "version": 1, "form": { "kind": "graph" } },
        "form": { "kind": "graph" },
    });
    let (record, answer) = app
        .call_wire(&client, "rerun_workflow_run_in_caller", call, &[])
        .await;
    assert_eq!(answer["kind"], "deferred", "{answer}");
    let report = relay_pass(&h.pool, &app).await;
    assert_eq!((report.applied, report.refused.len()), (0, 1), "{report:?}");
    let reader = answer_client(h.db.url(), app.manifest.clone());
    let refusal = wire_answer_refusal(&reader, &record).await;
    assert_eq!(refusal["class"], "RunOfAnotherDefinition", "{refusal}");
    assert_eq!(refusal["found"]["name"], DURABLE, "{refusal}");
    app.close().await;
}

#[tokio::test]
async fn an_outbox_task_rerun_stays_queued_when_the_read_of_its_source_loses_its_connection() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let source = failed_task_run(&fx).await;
    let call = json!({ "source": source.to_string(), "reason": "again" });
    let (record, answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", call, &[])
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let through_proxy = session_core_pool_for_test_url(&proxy.proxy_url_for(fx.pool.url()), 4);
    // The first reply that holds the name of the task is the reply of the read of the source.
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"plain_task"));
    let cut = relay_pass(&through_proxy, &app).await;
    assert_eq!(proxy.fired().0, 1, "the read of the source lost its reply");
    assert_eq!((cut.applied, cut.refused.len()), (0, 0), "{cut:?}");
    assert_eq!(app.row_count().await, 1, "the call stays queued");
    let next = relay_pass(&fx.core, &app).await;
    assert_eq!((next.applied, next.refused.len()), (1, 0), "{next:?}");
    assert_eq!(
        call_answer_outbox(&fx.core, &app.pool, StatementLog::Off, &app.outbox, &record)
            .await
            .expect("call_answer after the next pass"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id: record.command_id,
            source_task_run_id: source,
            rerun_root_task_run_id: source,
        })
    );
    app.close().await;
}

#[tokio::test]
async fn an_id_only_outbox_task_rerun_applies_and_an_absent_one_is_not_found() {
    if !in_own_process() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let source = failed_task_run(&fx).await;
    let absent =
        perennial_core_store::history::identity::uuid7::mint_task_id().expect("mint absent id");
    let (ok_record, ok_answer) = app
        .call_wire(
            &client,
            "rerun_task_run_in_caller",
            json!({ "source": source.to_string(), "reason": "id-only-ok" }),
            &[],
        )
        .await;
    assert_eq!(ok_answer["kind"], "queued", "{ok_answer}");
    let (absent_record, absent_answer) = app
        .call_wire(
            &client,
            "rerun_task_run_in_caller",
            json!({ "source": absent.to_string(), "reason": "id-only-absent" }),
            &[],
        )
        .await;
    assert_eq!(absent_answer["kind"], "queued", "{absent_answer}");
    let report = relay_app_outbox(
        &fx.core,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay handles both id-only task reruns");
    assert_eq!((report.applied, report.refused.len()), (1, 1));
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &ok_record
        )
        .await
        .expect("call_answer ok id-only task rerun"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id: ok_record.command_id,
            source_task_run_id: source,
            rerun_root_task_run_id: source,
        })
    );
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &absent_record
        )
        .await
        .expect("call_answer absent id-only task rerun"),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunNotFound { target_id: absent })
    );
    app.close().await;
}

/// The hook run is in the class of its workflow run, which cannot hold the new
/// run.
#[tokio::test]
async fn an_outbox_rerun_of_a_failed_hook_task_run_takes_the_class_of_its_task() {
    if !in_own_process() {
        return;
    }
    let h = hooked_harness().await;
    let source = failed_hook_run(&h).await;
    let app = AppOutboxFixture::new().await;
    let client = client_with_definitions(
        UNREACHABLE_PERENNIAL,
        app.manifest.clone(),
        outbox_definitions(),
    );
    let rerun = json!({ "source": source.to_string(), "reason": "again" });
    let (record, answer) = app
        .call_wire(&client, "rerun_task_run_in_caller", rerun, &[])
        .await;
    assert_eq!(answer["kind"], "queued", "{answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay answers the rerun of a hook run");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let class: i16 =
        h.db.client()
            .query_one(
                "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
                &[&record.command_id],
            )
            .await
            .expect("the new run")
            .get(0);
    assert_eq!(class, h.task_class_id);
    app.close().await;
    h.teardown().await;
}

#[tokio::test]
async fn an_id_only_outbox_workflow_rerun_applies_and_an_absent_one_is_not_found() {
    if !in_own_process() {
        return;
    }
    let h =
        perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::harness()
            .await;
    let app = AppOutboxFixture::new().await;
    let mut defs = durable_definitions();
    for workflow in &mut defs.workflows {
        workflow.signals.clear();
    }
    for version in &mut defs.workflow_versions {
        version.signals.clear();
    }
    let client = client_with_definitions(UNREACHABLE_PERENNIAL, app.manifest.clone(), defs);
    let source = failed_run(&h).await;
    let absent = perennial_core_store::history::identity::uuid7::mint_workflow_id()
        .expect("mint absent wf id");
    let (ok_record, ok_answer) = app
        .call_wire(
            &client,
            "rerun_workflow_run_in_caller",
            json!({
                "source": source.to_string(),
                "reason": "id-only-wf-ok",
                "form": { "kind": "durable_function" },
            }),
            &[],
        )
        .await;
    assert_eq!(ok_answer["kind"], "deferred", "{ok_answer}");
    // A ref made from an id names the form of its run and no workflow: a source
    // of the other form is refused.
    let (graph_record, graph_answer) = app
        .call_wire(
            &client,
            "rerun_workflow_run_in_caller",
            json!({
                "source": source.to_string(),
                "reason": "id-only-wf-graph",
                "form": { "kind": "graph" },
            }),
            &[],
        )
        .await;
    assert_eq!(graph_answer["kind"], "deferred", "{graph_answer}");
    let (absent_record, absent_answer) = app
        .call_wire(
            &client,
            "rerun_workflow_run_in_caller",
            json!({
                "source": absent.to_string(),
                "reason": "id-only-wf-absent",
                "form": { "kind": "durable_function" },
            }),
            &[],
        )
        .await;
    assert_eq!(absent_answer["kind"], "deferred", "{absent_answer}");
    let report = relay_app_outbox(
        &h.pool,
        &app.pool,
        &app.outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("the relay handles the id-only workflow reruns");
    assert_eq!((report.applied, report.refused.len()), (1, 2));
    assert_eq!(
        call_answer_outbox(
            &h.pool,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &graph_record
        )
        .await
        .expect("call_answer of the rerun by a graph ref"),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunOfAnotherDefinition {
            target_id: source,
        })
    );
    assert_eq!(
        call_answer_outbox(
            &h.pool,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &ok_record
        )
        .await
        .expect("call_answer ok id-only workflow rerun"),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: ok_record.command_id,
            rerun_of_workflow_run_id: source,
            rerun_root_workflow_run_id: source,
            form: WorkflowForm::DurableFunction,
        })
    );
    assert_eq!(
        call_answer_outbox(
            &h.pool,
            &app.pool,
            StatementLog::Off,
            &app.outbox,
            &absent_record
        )
        .await
        .expect("call_answer absent id-only workflow rerun"),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunNotFound { target_id: absent })
    );
    app.close().await;
    h.teardown().await;
}
