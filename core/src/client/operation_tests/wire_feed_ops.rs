//! The feed calls and the operator calls through `ClientCore::run_wire`, on
//! a database: one round trip of each, the value refusal of each bounded
//! member with its argument, and the live check of a clean database and of a
//! database with one live problem.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use chrono::Utc;
use serde_json::{json, Value};

use crate::check::CheckedClient;
use crate::client::client_core::tests::{app_code, checked_on, empty_definitions, small_config};
use crate::client::operation_tests::wire_support::{answered, refused, WireFixture};
use crate::client::ClientCore;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::client_settings::app_settings::{
    LogFormat, OtlpEndpoint, SendsAndStarts, TelemetrySettings,
};
use perennial_core_model::client_settings::worker_settings::SchedulerSettings;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::app_databases::AppDatabases;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
use perennial_core_model::core::id_texts::{FeedPositionText, WorkerIdText};
use perennial_core_model::events::{decode_event, AnyEvent};
use perennial_core_model::worker_manifest::MetricsEndpoint;
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::client_calls::config::{
    ClientConfig, ClientConfigData, WorkerChoice,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::connect_inputs::ConnectInputs;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::PoolProfile;
use perennial_core_store::feed::sequencer::{sequence_once, SequenceBatch, SequenceScope};
use perennial_core_store::test_support::sql;

/// The live check codes that the settings of the test server decide, not
/// the state of the test database.
const SERVER_SETTING_CODES: [&str; 6] = [
    "SYNCHRONOUS_REPLICATION_OFF",
    "STATEMENT_TIMEOUT_OFF",
    "POOLED_SESSION_LACKS_PLANNER_SETTINGS",
    "SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED",
    "VALUE_COMPRESSION_WITHOUT_LZ4",
    "IDLE_TRANSACTION_TIMEOUT_OFF",
];

/// One minute in microseconds: the shortest lag of a feed reader.
const ONE_MINUTE_MICROS: i64 = 60_000_000;

fn position_text(position: FeedPositionText) -> String {
    position.to_text().expect("a position has a text form")
}

fn register_args(name: &str, max_lag: i64) -> Value {
    json!({"name": name, "start": {"kind": "now"}, "max_lag": max_lag})
}

async fn sequence(fixture: &WireFixture) {
    let _moved = sequence_once(
        &fixture.fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer runs");
}

/// The answer of `op` with `args` on the client `client`.
async fn call_on(client: &ClientCore, op: &str, args: Value) -> WireReply {
    let call = WireCall {
        meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("the metadata writes"),
        values: Vec::new(),
    };
    client.run_wire(call, CallForm::Async).await
}

fn assert_value_refusal(record: &Value, code: &str, field: &str) {
    assert_eq!(record["class"], "InvalidCall", "{record}");
    assert_eq!(record["code"], code, "{record}");
    assert_eq!(record["field"], field, "{record}");
}

#[tokio::test]
async fn a_wire_register_answers_the_position_and_a_second_register_answers_that_the_name_is_registered(
) {
    let fixture = WireFixture::new().await;
    let args = register_args("audit", ONE_MINUTE_MICROS);
    let (first, _) = answered(
        fixture
            .call("register_feed_reader", args.clone(), &[])
            .await,
    );
    assert_eq!(first["already_registered"], false);
    assert_eq!(
        first["position"],
        position_text(FeedPositionText::end_of_group(0))
    );
    let (second, _) = answered(fixture.call("register_feed_reader", args, &[]).await);
    assert_eq!(second["already_registered"], true);
    assert_eq!(second["position"], first["position"]);
}

#[tokio::test]
async fn a_wire_register_with_a_lag_under_one_minute_is_refused_on_max_lag() {
    let fixture = WireFixture::new().await;
    let reply = fixture
        .call(
            "register_feed_reader",
            register_args("hasty", ONE_MINUTE_MICROS - 1),
            &[],
        )
        .await;
    assert_value_refusal(&refused(reply), "DURATION_OUT_OF_RANGE", "max_lag");
}

#[tokio::test]
async fn a_wire_unregister_removes_the_reader_once_and_then_finds_it_absent() {
    let fixture = WireFixture::new().await;
    let _registered = answered(
        fixture
            .call(
                "register_feed_reader",
                register_args("gone", ONE_MINUTE_MICROS),
                &[],
            )
            .await,
    );
    let (first, _) = answered(
        fixture
            .call("unregister_feed_reader", json!({"name": "gone"}), &[])
            .await,
    );
    assert_eq!(first["already_absent"], false);
    let (second, _) = answered(
        fixture
            .call("unregister_feed_reader", json!({"name": "gone"}), &[])
            .await,
    );
    assert_eq!(second["already_absent"], true);
}

#[tokio::test]
async fn a_wire_feed_call_with_an_empty_or_too_long_reader_name_is_refused_on_name() {
    let fixture = WireFixture::new().await;
    let after = position_text(FeedPositionText::end_of_group(0));
    for name in [String::new(), "n".repeat(256)] {
        let calls = [
            (
                "register_feed_reader",
                register_args(&name, ONE_MINUTE_MICROS),
            ),
            ("unregister_feed_reader", json!({ "name": name })),
            (
                "read_feed",
                json!({"name": name, "after": after, "max_wait": 0}),
            ),
        ];
        for (operation, args) in calls {
            let reply = fixture.call(operation, args, &[]).await;
            assert_value_refusal(&refused(reply), "NAME_INVALID", "name");
        }
    }
}

#[tokio::test]
async fn a_wire_read_answers_each_event_in_the_wire_form_of_the_event_contract() {
    let fixture = WireFixture::new().await;
    let _registered = answered(
        fixture
            .call(
                "register_feed_reader",
                register_args("window", ONE_MINUTE_MICROS),
                &[],
            )
            .await,
    );
    let _run = fixture.send_task_run("plain_task", b"{\"n\":1}").await;
    sequence(&fixture).await;
    let after = position_text(FeedPositionText::end_of_group(0));
    let (answer, _) = answered(
        fixture
            .call(
                "read_feed",
                json!({"name": "window", "after": after, "max_wait": 1_000_000}),
                &[],
            )
            .await,
    );
    assert_eq!(answer["kind"], "window");
    let events = answer["events"].as_array().expect("a list of events");
    assert_eq!(events.len(), 1);
    assert_eq!(answer["last_position"], events[0]["position"]);
    assert!(events[0]["at"].is_i64());
    let decoded = decode_event(&events[0]["notice"]).expect("the event contract decodes it");
    assert!(matches!(decoded, AnyEvent::FeedNotice(_)));
}

#[tokio::test]
async fn a_wire_read_with_a_negative_max_wait_is_refused_and_one_of_zero_reads_once() {
    let fixture = WireFixture::new().await;
    let after = position_text(FeedPositionText::end_of_group(0));
    let negative = fixture
        .call(
            "read_feed",
            json!({"name": "idle", "after": after, "max_wait": -1}),
            &[],
        )
        .await;
    assert_value_refusal(&refused(negative), "DURATION_OUT_OF_RANGE", "max_wait");
    let zero = fixture
        .call(
            "read_feed",
            json!({"name": "idle", "after": after, "max_wait": 0}),
            &[],
        )
        .await;
    let record = refused(zero);
    assert_eq!(
        record["class"], "FeedReaderNotRegistered",
        "a wait of zero is read as any wait is: {record}"
    );
}

#[tokio::test]
async fn a_wire_read_after_a_text_form_of_another_kind_is_refused_on_after() {
    let fixture = WireFixture::new().await;
    let worker = WorkerIdText(7).to_text().expect("a worker text form");
    let reply = fixture
        .call(
            "read_feed",
            json!({"name": "idle", "after": worker, "max_wait": 1_000}),
            &[],
        )
        .await;
    assert_value_refusal(&refused(reply), "TEXT_OF_ANOTHER_KIND", "after");
}

#[tokio::test]
async fn a_wire_position_read_answers_the_text_form_of_the_last_group() {
    let fixture = WireFixture::new().await;
    let (answer, _) = answered(fixture.call("read_feed_position", json!({}), &[]).await);
    let text = answer.as_str().expect("a text form");
    assert_eq!(
        FeedPositionText::parse(text).expect("the text form parses"),
        FeedPositionText::end_of_group(0)
    );
}

fn every_task_run(page_size: i64) -> Value {
    json!({
        "filter": {
            "kind": "open_task_runs",
            "target": {"kind": "every_task"},
            "states": ["WAITING", "CLAIMED"],
            "before": null,
        },
        "page_size": page_size,
        "after": null,
    })
}

#[tokio::test]
async fn a_wire_list_answers_the_sent_run_with_its_state_in_a_page_of_one_snapshot() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let (page, _) = answered(fixture.call("list_runs", every_task_run(10), &[]).await);
    let items = page["items"].as_array().expect("a list of runs");
    assert_eq!(items.len(), 1);
    assert_eq!(
        items[0]["run"],
        json!({"kind": "task", "id": run.uuid().to_string()})
    );
    assert_eq!(items[0]["name"], "plain_task");
    assert_eq!(
        items[0]["state"],
        json!({"kind": "task", "state": "WAITING"})
    );
    assert_eq!(items[0]["quarantine"], Value::Null);
    assert_eq!(page["next_page"], Value::Null);
    let position = page["position"].as_str().expect("a position");
    assert!(FeedPositionText::parse(position).is_ok());
}

#[tokio::test]
async fn a_wire_list_of_a_page_above_the_maximum_is_refused_on_page_size() {
    let fixture = WireFixture::new().await;
    let reply = fixture.call("list_runs", every_task_run(1_001), &[]).await;
    assert_value_refusal(&refused(reply), "COUNT_OUT_OF_RANGE", "page_size");
}

#[tokio::test]
async fn a_wire_list_of_a_task_with_an_empty_name_is_refused_on_filter() {
    let fixture = WireFixture::new().await;
    let mut args = every_task_run(10);
    args["filter"]["target"] = json!({"kind": "task", "name": ""});
    let reply = fixture.call("list_runs", args, &[]).await;
    assert_value_refusal(&refused(reply), "NAME_INVALID", "filter");
}

#[tokio::test]
async fn a_wire_health_read_answers_the_workers_and_each_check() {
    let fixture = WireFixture::new().await;
    let (report, _) = answered(fixture.call("read_health", json!({}), &[]).await);
    let names: Vec<&str> = report["checks"]
        .as_array()
        .expect("a list of checks")
        .iter()
        .map(|check| check["name"].as_str().expect("a check name"))
        .collect();
    assert_eq!(
        names,
        vec![
            "SCHEMA",
            "FUTURE_ID_RANGES",
            "FEED_READER_LAG",
            "TASK_BODY_MISSING",
            "FEED_SEQUENCER_LAG",
            "PINNED_RANGES",
            "ENDING_RUNS",
            "UNSERVED_ROUTES",
            "APP_DATABASE_RELAYS",
        ]
    );
    let workers = &report["workers"];
    let listed = workers["workers"].as_array().expect("a list").len();
    assert!(listed >= 1, "{report}");
    assert!(report["child_exits"].is_array());
}

fn drain_args(worker: i32, reason: &str) -> Value {
    json!({
        "worker": WorkerIdText(worker).to_text().expect("a worker text form"),
        "reason": reason,
    })
}

#[tokio::test]
async fn a_wire_drain_answers_when_it_applied_and_a_second_drain_finds_the_worker_draining() {
    let fixture = WireFixture::new().await;
    let worker = fixture.fx.ids.worker_id;
    let (first, _) = answered(
        fixture
            .call("drain_worker", drain_args(worker, "deploy"), &[])
            .await,
    );
    assert_eq!(first["effect"], "APPLIED");
    assert!(first["applied_at"].is_i64());
    let (second, _) = answered(
        fixture
            .call("drain_worker", drain_args(worker, "deploy"), &[])
            .await,
    );
    assert_eq!(second["kind"], "already_in_target_state");
}

#[tokio::test]
async fn a_wire_drain_with_an_empty_reason_is_refused_on_reason() {
    let fixture = WireFixture::new().await;
    let reply = fixture
        .call(
            "drain_worker",
            drain_args(fixture.fx.ids.worker_id, ""),
            &[],
        )
        .await;
    assert_value_refusal(&refused(reply), "TEXT_SIZE_OUT_OF_RANGE", "reason");
}

fn client_on(url: &str) -> ClientCore {
    ClientCore::create(checked_on(
        small_config(url),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

#[tokio::test]
async fn a_wire_registered_workflow_read_answers_the_versions_and_a_version_zero_is_refused_on_version(
) {
    let harness = GraphTestHarness::new(HarnessConfig::default()).await;
    let client = client_on(harness.db.url());
    let (workflow, _) = answered(
        call_on(
            &client,
            "read_registered_workflow",
            json!({"name": "wf.main", "version": null}),
        )
        .await,
    );
    assert_eq!(workflow["name"], "wf.main");
    let versions = workflow["versions"].as_array().expect("a list of versions");
    assert!(!versions.is_empty());
    assert!(versions[0]["version"].as_i64().expect("a version") >= 1);
    assert!(versions[0]["queue"].is_string());
    let reply = call_on(
        &client,
        "read_registered_workflow",
        json!({"name": "wf.main", "version": 0}),
    )
    .await;
    assert_value_refusal(&refused(reply), "COUNT_OUT_OF_RANGE", "version");
    let _closed = client.close().await;
}

#[tokio::test]
async fn a_wire_database_time_read_answers_the_clock_of_the_database_in_microseconds() {
    let fixture = WireFixture::new().await;
    let (answer, _) = answered(fixture.call("read_database_time", json!({}), &[]).await);
    let micros = answer.as_i64().expect("epoch microseconds");
    let drift = (Utc::now().timestamp_micros() - micros).abs();
    assert!(drift < 60_000_000, "the database clock is {drift} µs away");
}

#[tokio::test]
async fn a_wire_replay_test_of_a_database_with_no_durable_run_answers_a_clean_report() {
    let fixture = WireFixture::new().await;
    let (report, _) = answered(
        fixture
            .call("replay_test", json!({"max_runs": 10}), &[])
            .await,
    );
    assert_eq!(
        report,
        json!({"tested": 0, "not_tested": 0, "groups": [], "could_not_test": []})
    );
}

#[tokio::test]
async fn a_wire_replay_test_of_zero_runs_is_refused_on_max_runs() {
    let fixture = WireFixture::new().await;
    let reply = fixture
        .call("replay_test", json!({"max_runs": 0}), &[])
        .await;
    assert_value_refusal(&refused(reply), "COUNT_OUT_OF_RANGE", "max_runs");
}

/// The codes of the problems of a live check answer; none when it passed.
fn live_codes(answer: &Value) -> Vec<String> {
    match answer["kind"].as_str() {
        Some("passed") => Vec::new(),
        Some("problems") => answer["problems"]
            .as_array()
            .expect("a list of problems")
            .iter()
            .map(|problem| problem["code"].as_str().expect("a code").to_owned())
            .collect(),
        Some(_) | None => panic!("a live check answers passed or problems: {answer}"),
    }
}

/// The cluster settings that the worker of the task send fixture registers.
fn fixture_cluster_settings() -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit:
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                1_048_576,
            ),
        cluster_cap: None,
        worker_snapshot_days: 7,
        incident_record_days: 30,
        request_record_days: 7,
        batches_at_once: 4,
        lock_entries_for_other_apps:
            perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
    }
}

/// A client on `url` with no worker whose definitions declare only the
/// cluster settings `cluster`.
fn client_declaring(url: &str, cluster: ClusterSettingsDeclaration) -> ClientCore {
    let config = small_config(url);
    let data = ClientConfigData {
        database:
            perennial_core_model::client_settings::app_settings::DatabaseSettings::with_defaults(
                perennial_core_model::manifest::core_database_url(&config.database_url),
            ),
        app_databases: BTreeMap::new(),
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts: SendsAndStarts::Allowed,
        process_exit: perennial_core_model::process_exit::ProcessExit::default(),
        give_up_after: perennial_core_operations::client_calls::give_up::GiveUpAfter::default(),
        sites: perennial_core_model::client_settings::app_settings::ConfigSites::not_captured(),
    };
    let connect = ConnectInputs::parse_config(config, PoolProfile::Producer)
        .expect("the settings of the test parse");
    let mut definitions = empty_definitions();
    definitions.cluster_settings = cluster;
    ClientCore::create(CheckedClient::for_test(
        ClientFamily::Rust,
        ClientConfig::of_checked(
            data,
            connect,
            AppDatabases::none().manifest(),
            CheckedWorker::NoWorker,
        ),
        definitions,
        app_code(),
    ))
}

#[tokio::test]
async fn a_wire_live_check_of_a_clean_database_answers_only_the_findings_that_the_server_settings_decide(
) {
    let fixture = WireFixture::new().await;
    let client = client_declaring(fixture.fx.pool.url(), fixture_cluster_settings());
    let (answer, _) = answered(call_on(&client, "check_live", json!({})).await);
    for code in live_codes(&answer) {
        assert!(
            SERVER_SETTING_CODES.contains(&code.as_str()),
            "a clean database has no problem of its own: {answer}"
        );
    }
}

#[tokio::test]
async fn a_wire_live_check_answers_the_task_runs_of_a_dead_worker_as_a_live_problem() {
    let fixture = WireFixture::new().await;
    let _run = fixture.send_task_run("plain_task", b"{}").await;
    sql::query("UPDATE perennial.perennial_workers SET dead_at = alive_at WHERE worker_id = $1")
        .bind(fixture.fx.ids.worker_id)
        .execute(&fixture.fx.pool)
        .await
        .expect("the worker is declared dead");
    let (answer, _) = answered(fixture.call("check_live", json!({}), &[]).await);
    assert!(
        live_codes(&answer).contains(&"TASK_RUNS_WITHOUT_LIVE_WORKER".to_owned()),
        "{answer}"
    );
}
