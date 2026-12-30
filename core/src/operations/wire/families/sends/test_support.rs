//! The fixtures of the tests of the creating calls on the wire: a client on a
//! test database, the calls by wire form, and the JSON of the requests.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::broker::connect_inputs::ConnectInputs;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::PoolProfile;
use crate::check::CheckedClient;
use crate::client::client_core::tests::{app_code, empty_definitions, small_config};
use crate::client::ClientCore;
use crate::client_calls::call_form::CallForm;
use crate::client_calls::config::CheckedWorker;
use crate::client_calls::config::{ClientConfig, ClientConfigData, WorkerChoice};
use crate::client_settings::app_settings::{
    LogFormat, OtlpEndpoint, SendsAndStarts, TelemetrySettings,
};
use crate::client_settings::worker_settings::SchedulerSettings;
use crate::core::client_family::ClientFamily;
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::declarations::AppCodec;
use crate::core::defaults::STORED_VALUE_MAXIMUM;
use crate::core::fault_seam::{FaultSeam, IdClock};
use crate::core::value_codec::ValueCodec;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::rerun::CallerTransaction;
use crate::operations::wire::{WireCall, WireReply};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker_manifest::MetricsEndpoint;

/// The retention classes of the outbox tests: 14 days and forever for tasks
/// and workflows.
fn outbox_retention_classes() -> Vec<crate::core::declarations::RetentionClassDeclaration> {
    use crate::core::declarations::{RetentionClassDeclaration, RetentionFamily, RetentionKind};
    let mut classes = Vec::with_capacity(4);
    for family in [RetentionFamily::Task, RetentionFamily::Workflow] {
        for kind in [RetentionKind::Period { days: 14 }, RetentionKind::Forever] {
            classes.push(RetentionClassDeclaration { family, kind });
        }
    }
    classes
}

/// The workflow `wf.app` of the outbox tests: graph version 1 with the signal
/// `go` on the queue `default`.
fn outbox_workflow() -> (
    crate::core::declarations::WorkflowDeclaration,
    crate::core::declarations::WorkflowVersionDeclaration,
) {
    use crate::core::declarations::{
        RetentionKind, SignalDeclaration, WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline,
        WorkflowVersionBody, WorkflowVersionDeclaration,
    };
    use crate::core::task::execution::ExecutionMode;
    let workflow = WorkflowDeclaration {
        name: "wf.app".to_owned(),
        form: WorkflowForm::Graph,
        signals: vec![SignalDeclaration {
            name: "go".to_owned(),
            buffer_limit: 8,
            match_key_rule: crate::core::keys::MatchKeyRule::NotTaken,
        }],
        published_value_names: Vec::new(),
    };
    let version = WorkflowVersionDeclaration {
        workflow_name: "wf.app".to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        body: WorkflowVersionBody::Graph,
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        signals: vec!["go".to_owned()],
        retention: Some(RetentionKind::Period { days: 14 }),
    };
    (workflow, version)
}

/// The app definitions of the outbox tests: the queued task `plain_task` with
/// its queue and retention classes, and the graph workflow `wf.app` version 1
/// with the signal `go`.
pub(crate) fn outbox_definitions() -> crate::core::declarations::AppDefinitions {
    use crate::core::declarations::{
        ClusterSettingsDeclaration, QueueDeclaration, RetentionKind, TaskDeclaration,
        TaskOptionsSpec, TaskPlacement,
    };
    use crate::core::task::execution::ExecutionMode;
    let (workflow, version) = outbox_workflow();
    crate::core::declarations::AppDefinitions {
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        retention_classes: outbox_retention_classes(),
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: "plain_task".to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(br#"{"retry_policy":null}"#.to_vec()),
            published_value_names: Vec::new(),
        }],
        workflows: vec![workflow],
        workflow_versions: vec![version],
        code_schedules: crate::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    }
}

/// A client of the family Rust on the database `url`, with the app databases
/// `app_databases`, no worker and plain values.
pub(crate) fn client_with(url: &str, app_databases: AppDatabasesManifest) -> ClientCore {
    client_with_faults(url, app_databases, FaultSeam::Production)
}

/// The client of [`client_with`] under the fault seam `faults`.
pub(crate) fn client_with_faults(
    url: &str,
    app_databases: AppDatabasesManifest,
    faults: FaultSeam,
) -> ClientCore {
    client_giving_up_after(
        url,
        app_databases,
        faults,
        crate::client_calls::give_up::GiveUpAfter::default(),
    )
}

/// The client of [`client_with_faults`] with the bound `give_up_after`.
pub(crate) fn client_with_definitions(
    url: &str,
    app_databases: AppDatabasesManifest,
    definitions: crate::core::declarations::AppDefinitions,
) -> ClientCore {
    client_parts(
        url,
        app_databases,
        FaultSeam::Production,
        crate::client_calls::give_up::GiveUpAfter::default(),
        definitions,
        AppCodec::PlainValues,
    )
}

/// The client of [`client_with_definitions`] with the value codec `codec`.
pub(crate) fn client_with_definitions_and_codec(
    url: &str,
    app_databases: AppDatabasesManifest,
    definitions: crate::core::declarations::AppDefinitions,
    codec: Arc<dyn ValueCodec>,
) -> ClientCore {
    client_parts(
        url,
        app_databases,
        FaultSeam::Production,
        crate::client_calls::give_up::GiveUpAfter::default(),
        definitions,
        AppCodec::Codec(codec),
    )
}

pub(crate) fn client_giving_up_after(
    url: &str,
    app_databases: AppDatabasesManifest,
    faults: FaultSeam,
    give_up_after: crate::client_calls::give_up::GiveUpAfter,
) -> ClientCore {
    client_parts(
        url,
        app_databases,
        faults,
        give_up_after,
        empty_definitions(),
        AppCodec::PlainValues,
    )
}

fn client_parts(
    url: &str,
    app_databases: AppDatabasesManifest,
    faults: FaultSeam,
    give_up_after: crate::client_calls::give_up::GiveUpAfter,
    definitions: crate::core::declarations::AppDefinitions,
    codec: AppCodec,
) -> ClientCore {
    let config = small_config(url);
    let data = ClientConfigData {
        database: crate::client_settings::app_settings::DatabaseSettings::with_defaults(
            crate::manifest::core_database_url(&config.database_url),
        ),
        app_databases: app_databases.clone().into(),
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec,
        sends_and_starts: SendsAndStarts::Allowed,
        process_exit: crate::process_exit::ProcessExit::default(),
        give_up_after,
        sites: crate::client_settings::app_settings::ConfigSites::not_captured(),
    };
    let connect = ConnectInputs::parse_config(config, PoolProfile::Producer)
        .expect("the settings of the test parse");
    ClientCore::create_with(
        CheckedClient::for_test(
            ClientFamily::Rust,
            ClientConfig::of_checked(data, connect, app_databases, CheckedWorker::NoWorker),
            definitions,
            app_code(),
        ),
        faults,
        IdClock::Wall,
    )
}

/// A client on the database `url` under the fault seam `faults`, with no app
/// database.
pub(crate) fn client_under(url: &str, faults: FaultSeam) -> ClientCore {
    client_with_faults(
        url,
        AppDatabasesManifest::try_from(BTreeMap::new()).expect("no app database is a valid set"),
        faults,
    )
}

/// A client on the database `url` that declares no app database.
pub(crate) fn client_on(url: &str) -> ClientCore {
    client_with(
        url,
        AppDatabasesManifest::try_from(BTreeMap::new()).expect("no app database is a valid set"),
    )
}

fn wire_call(op: &str, args: Value, values: &[u8]) -> WireCall {
    let mut meta = json!({ "op": op });
    meta["args"] = args;
    WireCall {
        meta: serde_json::to_vec(&meta).expect("the metadata writes"),
        values: values.to_vec(),
    }
}

/// The bound of a call that loses every reply until it gives up.
pub(crate) const SHORT_GIVE_UP_MICROS: u64 = 300_000;

/// The reply of the call `op` with the bound `SHORT_GIVE_UP_MICROS` of its
/// own.
pub(crate) async fn call_giving_up_soon(
    client: &ClientCore,
    op: &str,
    args: Value,
    values: &[u8],
) -> WireReply {
    let mut meta = json!({ "op": op });
    meta["args"] = args;
    meta["give_up_after"] = json!(SHORT_GIVE_UP_MICROS);
    let call = WireCall {
        meta: serde_json::to_vec(&meta).expect("the metadata writes"),
        values: values.to_vec(),
    };
    client.run_wire(call, CallForm::Async).await
}

/// The reply of the call `op` with `args` and the value bytes `values`.
pub(crate) async fn call(client: &ClientCore, op: &str, args: Value, values: &[u8]) -> WireReply {
    client
        .run_wire(wire_call(op, args, values), CallForm::Async)
        .await
}

/// The reply of the call `op` in the caller's transaction `caller`.
pub(crate) async fn call_in<T: CallerTransaction>(
    client: &ClientCore,
    op: &str,
    args: Value,
    values: &[u8],
    caller: &mut T,
) -> WireReply {
    client
        .run_caller_wire(wire_call(op, args, values), caller, CallForm::Async)
        .await
}

/// A value slot of `length` bytes at `offset`.
pub(crate) fn slot(offset: usize, length: usize) -> Value {
    json!({ "offset": offset, "length": length })
}

/// The slot of the whole value area `values`.
pub(crate) fn whole(values: &[u8]) -> Value {
    slot(0, values.len())
}

/// The task `name`: its queue and attempts are the ones that it registered.
pub(crate) fn task(name: &str) -> Value {
    json!({ "name": name })
}

/// A task item with the input `input`, priority 50, the 14-day retention of
/// the fixtures and no delay.
pub(crate) fn task_item(input: Value) -> Value {
    let mut item = json!({
        "priority": 50,
        "retention": { "kind": "days", "days": 14 },
        "due": { "kind": "now" },
    });
    item["input"] = input;
    item
}

/// A workflow item with the input `input`, the 14-day retention of the
/// harness, no delay and the deadline of the version.
pub(crate) fn workflow_item(input: Value) -> Value {
    let mut item = json!({
        "retention": { "kind": "days", "days": 14 },
        "due": { "kind": "now" },
        "deadline": { "kind": "of_version" },
    });
    item["input"] = input;
    item
}

/// A `Once` key `key` kept for an hour.
pub(crate) fn key(key: &str) -> Value {
    json!({ "key": key, "keep": { "kind": "window", "keep": 3_600_000_000_i64 } })
}

/// The class, the code and the field of a refusal record.
pub(crate) fn class_code_field(record: &Value) -> (String, String, String) {
    let text = |name: &str| record[name].as_str().unwrap_or("").to_owned();
    (text("class"), text("code"), text("field"))
}

/// Asserts that `record` refuses a batch for its item `item`, whose argument
/// `field` fails the check `code`.
pub(crate) fn assert_batch_item_refused(record: &Value, item: u16, code: &str, field: &str) {
    let refused = json!({
        "class": record["class"],
        "code": record["code"],
        "item": record["item"],
        "cause": record["cause"],
    });
    assert_eq!(
        refused,
        json!({
            "class": "BatchItemRefused",
            "code": "BATCH_ITEM_REFUSED",
            "item": item,
            "cause": { "class": "InvalidCall", "code": code, "field": field },
        }),
        "{record}"
    );
}

/// A due time in the year 2100, in microseconds.
pub(crate) const DUE_MICROS: i64 = 4_102_444_800_000_000;

/// The members that make an item of a batch refused, each with the code and
/// the field of the check: a value outside its bound, and `deadline`, which is
/// at the due time [`DUE_MICROS`] and so not after it. `deadline_field` is the
/// name that a refusal gives the member `deadline` of the item.
pub(crate) fn refused_item_members(
    deadline: &Value,
    deadline_field: &'static str,
) -> [(Value, &'static str, &'static str); 5] {
    [
        (json!({ "priority": 0 }), "COUNT_OUT_OF_RANGE", "priority"),
        (
            json!({ "retention": { "kind": "days", "days": 0 } }),
            "COUNT_OUT_OF_RANGE",
            "retention",
        ),
        (
            json!({ "key": { "key": "", "keep": { "kind": "forever" } } }),
            "TEXT_SIZE_OUT_OF_RANGE",
            "key",
        ),
        (
            json!({ "key": { "key": "k", "keep": { "kind": "window", "keep": -1 } } }),
            "DURATION_OUT_OF_RANGE",
            "key.keep",
        ),
        (
            json!({
                "due": { "kind": "at", "at": DUE_MICROS },
                "deadline": deadline,
            }),
            "DEADLINE_NOT_AFTER_DUE_TIME",
            deadline_field,
        ),
    ]
}

/// `item` with the members of `changed` in place of its own.
pub(crate) fn with_members(mut item: Value, changed: &Value) -> Value {
    let members = changed.as_object().expect("the changed members");
    for (name, value) in members {
        item[name] = value.clone();
    }
    item
}

/// The id of the run in the member `run` of `value`.
pub(crate) fn run_of(value: &Value) -> Uuid {
    Uuid::parse_str(value["run"].as_str().expect("a run id")).expect("a uuid")
}

/// Sends a run of `plain_task`, begins its attempt and ends it failed: a
/// source that a rerun accepts.
pub(crate) async fn failed_task_run(fixture: &TaskSendFixture) -> Uuid {
    let item = TaskSendItem::new(
        "plain_task",
        fixture.period_14d_class,
        b"{\"s\":1}".to_vec(),
    );
    failed_run_of(fixture, &item).await
}

/// Sends the run `item`, begins its attempt and ends it failed. The input may
/// have any size that the registered limit accepts.
pub(crate) async fn failed_run_of(fixture: &TaskSendFixture, item: &TaskSendItem) -> Uuid {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES (9101, 'CUSTOM_FAIL') ON CONFLICT (code) DO NOTHING",
    )
    .execute(&fixture.pool)
    .await
    .expect("seed an error code");
    let config = PrepareSendConfig::default().with_stored_value_limit(STORED_VALUE_MAXIMUM);
    let prepared = prepare_task_send(item, &config).expect("prepares");
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the source sends");
    let id = match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("begin the attempt");
    let _status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL', \
             p_error_message => 'boom')",
    )
    .bind(id)
    .bind(item.retention_class_id)
    .bind(fixture.ids.worker_id)
    .bind(generation)
    .fetch_one(&fixture.pool)
    .await
    .expect("end the run failed");
    id
}

/// The count of task runs of the id `id`.
pub(crate) async fn task_runs_of(fixture: &TaskSendFixture, id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await
        .expect("count the task runs of an id")
}
