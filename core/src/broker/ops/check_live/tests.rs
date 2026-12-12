//! The live check against PostgreSQL: one test for each finding, and the
//! pure sizing of the lock table.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::time::Duration;

use super::{
    check_live, BindingOwner, DecodeSample, LiveCheckAnswer, LiveCheckInputs, LiveFinding,
    SeparateAppDatabaseConnection, TaskReference, DECODE_SAMPLE_MAXIMUM,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::outbox::{ensure_app_outbox_schema, AppOutbox};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    ClusterSettingsDeclaration, ExecutionMode, RegistrationRequest, RunLimitDeclaration,
    RunLimitScope, RunLimitWhenFull, SegmentLimit, SignalDeclaration, TaskDeclaration, TaskKind,
    TaskOptionsSpec, WorkerIdentity, WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline,
    WorkflowVersionDeclaration,
};
use crate::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayWake, SeparateAppDatabase,
};
use crate::core::config::bounded::BoundedU32;
use crate::core::config::worker_profile::{
    input, IsolatedChildren, IsolatedSetting, ParentPool, PoolSizeSetting, WorkerProfile,
};
use crate::core::config::AppConfig;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::task::Execution;
use crate::core::value_codec::{CodecContext, ValueCodec};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::{TestDatabase, TEST_KEY_HORIZON};
use crate::worker::connection_fit::{
    AppDatabaseRelayConnections, ServerAddress, WorkerWorkloadKind,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

/// A declaration of this build: the named tasks, and the named graph
/// workflows (version 1) with their signals.
fn declared(tasks: &[&str], workflows: &[(&str, &[&str])]) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "check".to_owned(),
            process_name: "check".to_owned(),
            capabilities: vec![1],
        },
        prefetch_buffer: 0,
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        queues: Vec::new(),
        run_limits: Vec::new(),
        tasks: tasks
            .iter()
            .map(|name| TaskDeclaration {
                name: (*name).to_owned(),
                kind: TaskKind::Queued,
                queue_name: Some("default".to_owned()),
                execution_mode: Some(ExecutionMode::SharedAsync),
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                run_limit: None,
                published_value_names: Vec::new(),
            })
            .collect(),
        workflows: workflows
            .iter()
            .map(|(name, signals)| WorkflowDeclaration {
                name: (*name).to_owned(),
                form: WorkflowForm::Graph,
                signals: signals
                    .iter()
                    .map(|signal| SignalDeclaration {
                        name: (*signal).to_owned(),
                        buffer_limit: 2,
                    })
                    .collect(),
                published_value_names: Vec::new(),
            })
            .collect(),
        workflow_versions: workflows
            .iter()
            .map(|(name, signals)| WorkflowVersionDeclaration {
                workflow_name: (*name).to_owned(),
                version: 1,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::SharedAsync,
                run_limit: None,
                run_deadline: WorkflowRunDeadline::NoDeadline,
                segment_limit: SegmentLimit::NoSegments,
                run_hooks: Vec::new(),
                step_definitions: Vec::new(),
                observed_definitions: Vec::new(),
                sent_definitions: Vec::new(),
                signals: signals.iter().map(|signal| (*signal).to_owned()).collect(),
            })
            .collect(),
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            cluster_cap_stripes: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
        },
    }
}

const ALL_TASKS: [&str; 8] = [
    "t.echo", "t.a", "t.b", "t.c", "t.d", "t.e", "t.slow", "t.fail",
];
const ALL_WORKFLOWS: [(&str, &[&str]); 3] =
    [("wf.main", &[]), ("wf.child", &[]), ("wf.grandchild", &[])];

fn config_of(url: &str) -> AppConfig {
    AppConfig::from_database_url(url.to_owned(), TEST_KEY_HORIZON)
}

async fn run(
    harness: &GraphTestHarness,
    declared: &RegistrationRequest,
    config: &AppConfig,
    codec: Option<&dyn ValueCodec>,
    separate: &[SeparateAppDatabaseConnection],
) -> Vec<LiveFinding> {
    let inputs = LiveCheckInputs {
        declared,
        config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: separate,
    };
    match check_live(&harness.pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed => Vec::new(),
        LiveCheckAnswer::Problems(findings) => findings,
    }
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            0,
            "only",
            GraphTaskNodeSpec::new("t.echo"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
    }
}

#[tokio::test]
async fn check_live_all_checks_pass_for_the_declared_registry_with_no_open_run() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let findings = run(
        &harness,
        &declared(&ALL_TASKS, &ALL_WORKFLOWS),
        &config,
        None,
        &[],
    )
    .await;
    assert!(findings.is_empty(), "{findings:?}");
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_dropped_version_with_open_runs() {
    let harness = GraphTestHarness::default_harness().await;
    let run_id = harness.start_graph("wf.main", 1, b"{}").await;
    let config = config_of(harness.db.url());
    let without_main = [("wf.child", &[][..]), ("wf.grandchild", &[][..])];
    let findings = run(
        &harness,
        &declared(&ALL_TASKS, &without_main),
        &config,
        None,
        &[],
    )
    .await;
    let dropped: Vec<_> = findings
        .iter()
        .filter_map(|finding| {
            let LiveFinding::VersionDroppedWithOpenRuns {
                workflow,
                version,
                open_runs,
            } = finding
            else {
                return None;
            };
            Some((workflow.as_str(), *version, *open_runs))
        })
        .collect();
    assert_eq!(dropped, [("wf.main", 1, 1)], "run {run_id}");
    let declared_again = run(
        &harness,
        &declared(&ALL_TASKS, &ALL_WORKFLOWS),
        &config,
        None,
        &[],
    )
    .await;
    assert!(declared_again.is_empty(), "{declared_again:?}");
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_removed_or_broken_graph_builder() {
    let harness = GraphTestHarness::default_harness().await;
    harness.start_graph("wf.main", 1, b"{}").await;
    let config = config_of(harness.db.url());
    let without_main = [("wf.child", &[][..])];
    let findings = run(
        &harness,
        &declared(&ALL_TASKS, &without_main),
        &config,
        None,
        &[],
    )
    .await;
    let unbuilt: Vec<_> = findings
        .iter()
        .filter_map(|finding| {
            let LiveFinding::GraphBuilderRemoved {
                workflow,
                unbuilt_runs,
                ..
            } = finding
            else {
                return None;
            };
            Some((workflow.as_str(), *unbuilt_runs))
        })
        .collect();
    assert_eq!(unbuilt, [("wf.main", 1)]);
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_removed_referenced_task() {
    let harness = GraphTestHarness::default_harness().await;
    harness.start_graph("wf.main", 1, b"{}").await;
    let config = config_of(harness.db.url());
    let without_a: Vec<&str> = ALL_TASKS
        .iter()
        .copied()
        .filter(|name| *name != "t.a")
        .collect();
    let findings = run(
        &harness,
        &declared(&without_a, &ALL_WORKFLOWS),
        &config,
        None,
        &[],
    )
    .await;
    let removed: Vec<_> = findings
        .iter()
        .filter_map(|finding| {
            let LiveFinding::TaskRemovedWhileReferenced {
                task,
                workflow,
                version,
                reference,
            } = finding
            else {
                return None;
            };
            Some((task.as_str(), workflow.as_str(), *version, *reference))
        })
        .collect();
    assert_eq!(removed, [("t.a", "wf.main", 1, TaskReference::WaitEdge)]);
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_removed_awaited_signal() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 2));
    let mut harness = GraphTestHarness::new(cfg).await;
    harness.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                0,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_digest: None,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    harness.start_graph("wf.sig", 1, b"{}").await;
    harness.drive_until_quiescent(None, 5).await;
    let config = config_of(harness.db.url());
    let with_signal = [
        ("wf.main", &[][..]),
        ("wf.child", &[][..]),
        ("wf.grandchild", &[][..]),
        ("wf.sig", &["approval"][..]),
    ];
    let kept = run(
        &harness,
        &declared(&ALL_TASKS, &with_signal),
        &config,
        None,
        &[],
    )
    .await;
    assert!(kept.is_empty(), "{kept:?}");
    let without_signal = [
        ("wf.main", &[][..]),
        ("wf.child", &[][..]),
        ("wf.grandchild", &[][..]),
        ("wf.sig", &[][..]),
    ];
    let findings = run(
        &harness,
        &declared(&ALL_TASKS, &without_signal),
        &config,
        None,
        &[],
    )
    .await;
    let removed: Vec<_> = findings
        .iter()
        .filter_map(|finding| {
            let LiveFinding::SignalRemovedWhileAwaited {
                workflow,
                signal,
                awaiting_runs,
            } = finding
            else {
                return None;
            };
            Some((workflow.as_str(), signal.as_str(), *awaiting_runs))
        })
        .collect();
    assert_eq!(removed, [("wf.sig", "approval", 1)]);
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_run_limit_seed_differs_from_the_live_max_open() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    request.run_limits = vec![RunLimitDeclaration {
        name: "wf_limit".to_owned(),
        initial_max_open: 3,
        place_reuse_after: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }];
    harness
        .db
        .client()
        .execute(
            "INSERT INTO horsies.horsies_run_limits (run_limit_id, max_open, when_full, name) \
             VALUES (1, 9, 1, 'wf_limit')",
            &[],
        )
        .await
        .expect("insert the limit");
    let findings = run(&harness, &request, &config, None, &[]).await;
    assert!(
        findings.iter().any(|finding| matches!(
            finding,
            LiveFinding::RunLimitMaxOpenDiffersFromSeed {
                live_max_open: 9,
                seed_max_open: 3,
                ..
            }
        )),
        "{findings:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_a_binding_of_another_scope_than_its_limit_is_found() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    harness
        .db
        .client()
        .execute(
            "INSERT INTO horsies.horsies_run_limits (run_limit_id, max_open, when_full, name) \
             VALUES (1, 9, 1, 'wf_limit')",
            &[],
        )
        .await
        .expect("insert the limit");
    let bound = harness
        .db
        .client()
        .execute(
            "UPDATE horsies.horsies_task_names SET run_limit_id = 1, run_limit_scope = 3 \
             WHERE name = $1",
            &[&ALL_TASKS[0]],
        )
        .await
        .expect("bind the task by hand");
    assert_eq!(bound, 1);
    let findings = run(&harness, &request, &config, None, &[]).await;
    assert!(
        findings.iter().any(|finding| matches!(
            finding,
            LiveFinding::RunLimitBindingScopeDiffersFromLimit {
                limit,
                owner: BindingOwner::Task { name },
                binding_scope: RunLimitScope::CreatingRun,
                limit_scope: RunLimitScope::WholeLimit,
            } if limit == "wf_limit" && name == ALL_TASKS[0]
        )),
        "{findings:?}"
    );
    harness.teardown().await;
}

/// A codec that decodes every value, one that erased every key, and one
/// that panics.
struct TestCodec(CodecMode);

#[derive(Clone, Copy)]
enum CodecMode {
    Decodes,
    Erased,
    Panics,
}

impl ValueCodec for TestCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        match self.0 {
            CodecMode::Decodes => Some(data.to_vec()),
            CodecMode::Erased => None,
            CodecMode::Panics => panic!("the test codec panics"),
        }
    }
}

/// Runs the check on `pool` with `codec` and a decode sample of `sample`
/// values, and counts the codec findings.
async fn codec_findings_of(
    fixture: &TaskSendFixture,
    codec: Option<&dyn ValueCodec>,
    sample: usize,
) -> usize {
    let config = config_of(fixture.pool.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec,
        sample: DecodeSample::new(sample).expect("a sample"),
        separate_databases: &[],
    };
    match check_live(&fixture.core, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed => 0,
        LiveCheckAnswer::Problems(findings) => findings
            .iter()
            .filter(|finding| matches!(finding, LiveFinding::ValueCodecCannotDecode { .. }))
            .count(),
    }
}

#[tokio::test]
async fn check_live_bounded_decode_and_codec_check() {
    let fixture = TaskSendFixture::new().await;
    for number in 0..2 {
        let item = TaskSendItem::new(
            "plain_task",
            fixture.period_14d_class,
            format!(r#"{{"n":{number}}}"#).into_bytes(),
        );
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let sent = send_task(
            &fixture.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send");
        let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
            panic!("expected Sent")
        };
        fixture
            .end_task_run_completed(task_run_id, fixture.period_14d_class)
            .await;
    }
    let stored = crate::test_support::connect(fixture.pool.url())
        .await
        .execute(
            "UPDATE horsies.horsies_task_run_ends SET result = E'\\\\x01aa'::bytea \
             WHERE result IS NOT NULL",
            &[],
        )
        .await
        .expect("store custom-encoded results");
    assert_eq!(stored, 2, "two task results are stored");

    assert_eq!(
        codec_findings_of(&fixture, None, 10).await,
        2,
        "no codec cannot decode a custom header"
    );
    let decoding = TestCodec(CodecMode::Decodes);
    assert_eq!(codec_findings_of(&fixture, Some(&decoding), 10).await, 0);
    let erased = TestCodec(CodecMode::Erased);
    assert_eq!(
        codec_findings_of(&fixture, Some(&erased), 10).await,
        0,
        "an erased key is not a problem"
    );
    let panicking = TestCodec(CodecMode::Panics);
    assert_eq!(codec_findings_of(&fixture, Some(&panicking), 10).await, 2);
    assert_eq!(
        codec_findings_of(&fixture, None, 1).await,
        1,
        "a sample of one decodes one value"
    );
    assert!(DecodeSample::new(0).is_err());
    assert!(DecodeSample::new(DECODE_SAMPLE_MAXIMUM + 1).is_err());
}

fn separate_connection(name: &str, url: &str, wake: RelayWake) -> SeparateAppDatabaseConnection {
    let database = AppDatabaseName::parse(name).expect("a name");
    let declared = SeparateAppDatabase::new(url, OutboxSchema::public(), wake);
    let environment = crate::db::ConnectionEnvironment::capture().expect("environment");
    SeparateAppDatabaseConnection {
        outbox: AppOutbox::of_declaration(database.clone(), &declared),
        pool: session_core_pool_for_test_url(url, 2),
        server: ServerAddress::of_url(url, &environment).expect("server"),
        relay: AppDatabaseRelayConnections::of(database.clone(), declared.relay_wake()),
        database,
    }
}

fn polling() -> RelayWake {
    RelayWake::Poll {
        every: crate::core::config::app_databases::RelayPollEvery::parse(Duration::from_secs(1))
            .expect("an interval"),
    }
}

#[tokio::test]
async fn check_live_separate_db_outbox_schema() {
    let harness = GraphTestHarness::default_harness().await;
    let app = TestDatabase::create_empty().await;
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let connection = separate_connection("orders", app.url(), polling());

    let missing = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    assert!(
        missing
            .iter()
            .any(|finding| matches!(finding, LiveFinding::AppOutboxTableMissing { .. })),
        "{missing:?}"
    );
    ensure_app_outbox_schema(&connection.pool, &connection.outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let installed = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    assert!(installed.is_empty(), "{installed:?}");

    let same = separate_connection("itself", harness.db.url(), polling());
    let itself = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&same),
    )
    .await;
    assert!(
        itself.iter().any(|finding| matches!(
            finding,
            LiveFinding::SeparateDatabaseIsHorsiesDatabase { .. }
        )),
        "{itself:?}"
    );
    connection.pool.close();
    app.drop().await;
    harness.teardown().await;
}

/// The usable connection slots of the test server.
async fn usable_slots(harness: &GraphTestHarness) -> u32 {
    let usable: i32 = harness
        .db
        .client()
        .query_one(
            "SELECT current_setting('max_connections')::int \
                    - current_setting('superuser_reserved_connections')::int \
                    - COALESCE(current_setting('reserved_connections', true), '0')::int",
            &[],
        )
        .await
        .expect("read the slots")
        .get(0);
    u32::try_from(usable).expect("usable slots")
}

fn profile_with_parent_pool(connections: u32) -> input::WorkerProfile {
    let profile = WorkerProfile {
        isolated: IsolatedSetting::IsolatedChildren(IsolatedChildren::new(
            BoundedU32::try_from(1).expect("one child"),
        )),
        pool: ParentPool {
            max_size: PoolSizeSetting::PoolSize {
                connections: BoundedU32::try_from(connections).expect("a pool size"),
            },
        },
        ..WorkerProfile::default()
    };
    input::WorkerProfile::from(profile)
}

#[tokio::test]
async fn check_live_connection_budget_incl_relays() {
    let harness = GraphTestHarness::default_harness().await;
    let usable = usable_slots(&harness).await;
    let app = TestDatabase::create_empty().await;
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);

    // one isolated child with a pool of 1, the listener, the beat: parent + 3.
    let mut config = config_of(harness.db.url());
    config
        .worker_profiles
        .insert("web".to_owned(), profile_with_parent_pool(usable - 3));
    let fits = run(&harness, &request, &config, None, &[]).await;
    assert!(
        !fits
            .iter()
            .any(|finding| matches!(finding, LiveFinding::ConnectionBudgetExceeded { .. })),
        "the worker alone fits exactly: {fits:?}"
    );

    let connection = separate_connection("orders", app.url(), polling());
    ensure_app_outbox_schema(&connection.pool, &connection.outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let with_relay = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    let exceeded: Vec<(u64, u32)> = with_relay
        .iter()
        .filter_map(|finding| {
            let LiveFinding::ConnectionBudgetExceeded { needed, usable, .. } = finding else {
                return None;
            };
            Some((*needed, *usable))
        })
        .collect();
    assert_eq!(
        exceeded,
        [(u64::from(usable) + 1, usable)],
        "the polling relay adds one connection on the server of the horsies database"
    );
    connection.pool.close();
    app.drop().await;
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_waiting_work_on_a_route_that_no_live_worker_serves() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"m":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
    };

    let unserved = route_findings_of(&fx, &inputs).await;
    let queue_id = fx.ids.queues["default"];
    insert_serving_worker(&client, fx.ids.worker_id, queue_id).await;
    let served = route_findings_of(&fx, &inputs).await;

    assert_eq!(unserved, [("default".to_owned(), Execution::Isolated)]);
    assert!(served.is_empty(), "{served:?}");
}

/// The routes of the unserved-route findings of one live check.
async fn route_findings_of(
    fx: &TaskSendFixture,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<(String, Execution)> {
    match check_live(&fx.core, StatementLog::Off, inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed => Vec::new(),
        LiveCheckAnswer::Problems(findings) => findings
            .into_iter()
            .filter_map(|finding| {
                let LiveFinding::WaitingWorkOnUnservedRoute { queue, execution } = finding else {
                    return None;
                };
                Some((queue, execution))
            })
            .collect(),
    }
}

/// A snapshot of a live worker that serves `queue_id` with two isolated seats.
async fn insert_serving_worker(client: &tokio_postgres::Client, worker_id: i32, queue_id: i16) {
    let queue_ids = vec![queue_id];
    let empty_i32: Vec<i32> = Vec::new();
    let empty_i16: Vec<i16> = Vec::new();
    client
        .execute(
            "INSERT INTO horsies.horsies_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 tasks_without_body, hostname, profile_name \
             ) VALUES ( \
                 $1, horsies.horsies_now(), horsies.horsies_now(), NULL, NULL, \
                 9001, NULL, 0, 0, 0, \
                 2, 0, 0, 0, \
                 0, 0, 1, $2, \
                 $3, $4, $4, $4, $4, \
                 $3, 'test-worker-host', NULL \
             )",
            &[&worker_id, &queue_ids, &empty_i32, &empty_i16],
        )
        .await
        .expect("insert the worker state snapshot");
}

#[tokio::test]
async fn check_live_lock_table_small_for_batches() {
    let harness = GraphTestHarness::default_harness().await;
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let mut config = config_of(harness.db.url());
    let default_run = run(&harness, &request, &config, None, &[]).await;
    assert!(
        !default_run
            .iter()
            .any(|finding| matches!(finding, LiveFinding::SharedLockTableSmallForBatches { .. })),
        "{default_run:?}"
    );
    config.batches_at_once = crate::core::defaults::BATCHES_AT_ONCE_MAXIMUM;
    let findings = run(&harness, &request, &config, None, &[]).await;
    let small = findings.iter().find_map(|finding| {
        let LiveFinding::SharedLockTableSmallForBatches {
            needed,
            table_entries,
            other_apps_margin,
        } = finding
        else {
            return None;
        };
        Some((*needed, *table_entries, *other_apps_margin))
    });
    let (needed, table, margin) = small.expect("the table is too small for 10,000 batches");
    assert!(needed > table - u64::from(margin));
    harness.teardown().await;
}

#[test]
fn the_lock_entries_needed_follow_the_sizing_formula() {
    use super::servers::needed_lock_entries;
    // no worker: batches only, 2 x 1,000 + 16 each.
    assert_eq!(needed_lock_entries(&[], 4), 8_064);
    assert_eq!(needed_lock_entries(&[], 0), 0);
    assert_eq!(super::LOCK_ENTRIES_PER_WORKER_BASE, 130);
    assert_eq!(super::LOCK_ENTRIES_PER_WAKE_UP_SEAT, 72);
    let _unused: BTreeMap<u8, u8> = BTreeMap::new();
}
