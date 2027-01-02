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

use super::registry::task_reference_of;
use super::AloneBecause;
use super::{
    check_live, DecodeSample, LiveCheckAnswer, LiveCheckInputs, LiveFinding, RegistryConflict,
    SeparateAppDatabaseConnection, TaskReference, DECODE_SAMPLE_MAXIMUM,
};
use perennial_core_db::db::{CorePool, CoreSettings, OtherSetting, SessionSetup};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_durable::host::{AppCode, AppCodeParts, WorkflowCode};
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, OutboxSchema, RelayWake, SeparateAppDatabase,
};
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::config::worker_profile::{
    input, IsolatedChildren, IsolatedSetting, ParentPool, PoolSizeSetting, WorkerProfile,
};
use perennial_core_model::core::config::AppConfig;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::{
    test_durable_body, ClusterSettingsDeclaration, EndHookDeadline, HookTargetSpec,
    QueueDeclaration, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, SignalDeclaration,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration,
    WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::value_codec::{CodecContext, CodecRoot, ValueCodec};
use perennial_core_model::model_test_support::key_horizon::TEST_KEY_HORIZON;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::outbox::{ensure_app_outbox_schema, AppOutbox};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::registries::refresh::{
    do_registry_duty, RefreshDone, WrittenRows,
};
use perennial_core_store::broker::registries::{
    register_worker, RegistrationError, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::task_placements::FoundBy;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_worker::worker::connection_fit::{
    AppDatabaseRelayConnections, ServerAddress, WorkerWorkloadKind,
};

mod samples;
mod schedule_sets;

fn default_retention_classes() -> Vec<RetentionClassDeclaration> {
    vec![
        RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        },
        RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        },
    ]
}

/// The steps of a graph of the harness: every task and every graph.
fn every_step(tasks: &[&str], workflows: &[(&str, &[&str])]) -> Vec<WaitTarget> {
    let mut steps = task_steps(tasks);
    steps.extend(
        workflows
            .iter()
            .map(|(name, _signals)| WaitTarget::Workflow((*name).to_owned())),
    );
    steps
}

fn task_steps(tasks: &[&str]) -> Vec<WaitTarget> {
    tasks
        .iter()
        .map(|name| WaitTarget::Task((*name).to_owned()))
        .collect()
}

/// A declaration of this build: the named tasks, and the named graph
/// workflows (version 1) with their signals and with [`every_step`].
fn declared(tasks: &[&str], workflows: &[(&str, &[&str])]) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "check".to_owned(),
            process_name: "check".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: default_retention_classes(),
        error_codes: Vec::new(),
        queues: Vec::new(),
        run_limits: Vec::new(),
        tasks: tasks
            .iter()
            .map(|name| TaskDeclaration {
                name: (*name).to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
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
                        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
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
                body: WorkflowVersionBody::Graph,
                run_hooks: Vec::new(),
                step_definitions: every_step(tasks, workflows),
                signals: signals.iter().map(|signal| (*signal).to_owned()).collect(),
                retention: Some(RetentionKind::Period { days: 14 }),
            })
            .collect(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: declared_cluster_settings(),
    }
}

fn declared_cluster_settings() -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit:
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                8_388_608,
            ),
        cluster_cap: None,
        worker_snapshot_days: 7,
        incident_record_days: 30,
        request_record_days: 1,
        batches_at_once: 4,
        lock_entries_for_other_apps:
            perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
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
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    match check_live(&harness.pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings
            .into_iter()
            .filter(|finding| !depends_on_the_server(finding))
            .collect(),
    }
}

/// The build of the check fits the open run. The run has an entry in the wake-up
/// queue and no worker lives, so its route is the one finding.
fn assert_only_the_run_waits_for_a_worker(findings: &[LiveFinding]) {
    assert!(
        matches!(
            findings,
            [LiveFinding::WaitingWorkOnUnservedRoute {
                queue,
                execution: ExecutionMode::SharedAsync,
            }] if queue == "default"
        ),
        "{findings:?}"
    );
}

/// The code of an app with no task, no workflow and no value type check.
fn empty_host() -> AppCode {
    AppCode::new(AppCodeParts {
        tasks: perennial_core_model::core::TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// A finding that the settings of the test server decide, not the test.
fn depends_on_the_server(finding: &LiveFinding) -> bool {
    matches!(
        finding,
        LiveFinding::SynchronousReplicationOff { .. }
            | LiveFinding::ServerDefaultIsolationNotReadCommitted { .. }
            | LiveFinding::ValueCompressionWithoutLz4 { .. }
            | LiveFinding::IdleTransactionTimeoutOff
            | LiveFinding::StatementTimeoutOff
            | LiveFinding::PooledSessionLacksPlannerSettings { .. }
    )
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.echo"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    assert_only_the_run_waits_for_a_worker(&declared_again);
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
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    // The run waits an hour for its signal, so no worker has to serve it now.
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

/// Another build registered the signal with a match key. The check of this
/// build says so as a finding, and an equal rule is no finding.
#[tokio::test]
async fn check_live_names_a_signal_that_the_registry_holds_with_another_match_key_rule() {
    use perennial_core_model::core::keys::MatchKeyRule;

    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 2));
    let harness = GraphTestHarness::new(cfg).await;
    let config = config_of(harness.db.url());
    let workflows = [
        ("wf.main", &[][..]),
        ("wf.child", &[][..]),
        ("wf.grandchild", &[][..]),
        ("wf.sig", &["approval"][..]),
    ];
    let request = declared(&ALL_TASKS, &workflows);
    let equal = run(&harness, &request, &config, None, &[]).await;
    assert!(equal.is_empty(), "{equal:?}");
    harness
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_signal_names SET match_key_rule = 2 WHERE name = 'approval'",
            &[],
        )
        .await
        .expect("the registration of another build");
    let findings = run(&harness, &request, &config, None, &[]).await;
    let [LiveFinding::SignalMatchKeyRuleDiffers {
        workflow,
        signal,
        stored: MatchKeyRule::Required,
        declared: MatchKeyRule::NotTaken,
    }] = findings.as_slice()
    else {
        panic!("one finding about the rule: {findings:?}");
    };
    assert_eq!((workflow.as_str(), signal.as_str()), ("wf.sig", "approval"));
    let problem = super::live_problems_of(&findings[0], &super::LiveSites::empty());
    assert_eq!(
        (problem.code, problem.severity),
        (
            crate::check::CheckProblemCode::SignalMatchKeyRuleChanged,
            crate::check::CheckSeverity::Finding
        )
    );
    assert_eq!(
        problem.detail.as_str(),
        "the registry holds the match key rule REQUIRED, this build declares NOT_TAKEN"
    );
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
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }];
    harness
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_run_limits \
             (run_limit_id, max_open, initial_max_open, when_full, name) \
             VALUES (1, 9, 9, 1, 'wf_limit')",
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
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    match check_live(&fixture.core, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => 0,
        LiveCheckAnswer::Problems { findings, .. } => findings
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
    let stored = perennial_core_store::test_support::connect(fixture.pool.url())
        .await
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = E'\\\\x01aa'::bytea \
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

/// A codec that decodes a value with one root of its context, and fails with any other.
struct RootCodec(CodecRoot);

impl ValueCodec for RootCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        match context.root == self.0 {
            true => Some(data.to_vec()),
            false => panic!("the codec was given another root than its own"),
        }
    }
}

#[tokio::test]
async fn the_codec_sample_decodes_a_rerun_result_with_the_root_of_its_chain() {
    let fixture = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fixture.period_14d_class, b"{}".to_vec());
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
    let chain_root = uuid::Uuid::from_u128(77);
    let connection = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    let marked = connection
        .execute(
            "UPDATE perennial.perennial_task_runs \
             SET origin = 3, rerun_of_task_run_id = $1, rerun_root_task_run_id = $1, rerun_epoch = 1 \
             WHERE id = $2",
            &[&chain_root, &task_run_id],
        )
        .await
        .expect("mark the task run as a rerun");
    assert_eq!(marked, 1);
    let stored = connection
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = E'\\\\x01aa'::bytea \
             WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("store a custom-encoded result");
    assert_eq!(stored, 1);
    let own_root = RootCodec(CodecRoot::task_run(chain_root));
    assert_eq!(
        codec_findings_of(&fixture, Some(&own_root), 10).await,
        0,
        "the result of a rerun decodes with the root of its chain"
    );
    let other_root = RootCodec(CodecRoot::task_run(task_run_id));
    assert_eq!(
        codec_findings_of(&fixture, Some(&other_root), 10).await,
        1,
        "a codec that needs another root cannot decode it"
    );
}

fn separate_connection(name: &str, url: &str, wake: RelayWake) -> SeparateAppDatabaseConnection {
    let database = AppDatabaseName::parse(name).expect("a name");
    let declared = SeparateAppDatabase::new(url, OutboxSchema::public(), wake);
    let environment = perennial_core_db::db::ConnectionEnvironment::capture().expect("environment");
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
        every: perennial_core_model::core::config::app_databases::RelayPollEvery::parse(
            Duration::from_secs(1),
        )
        .expect("an interval"),
    }
}

/// An outbox table that another Perennial installation owns is a problem of its
/// own: the workers of this app would not relay its calls.
#[tokio::test]
async fn check_live_reports_an_outbox_of_another_installation() {
    let harness = GraphTestHarness::default_harness().await;
    let app = TestDatabase::create_empty().await;
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let connection = separate_connection("orders", app.url(), polling());
    ensure_app_outbox_schema(&connection.pool, &connection.outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let _owned = perennial_core_store::test_support::connect(app.url())
        .await
        .execute(
            "INSERT INTO public.perennial_app_outbox_owner (installation_id) \
             VALUES (gen_random_uuid())",
            &[],
        )
        .await
        .expect("another installation owns the outbox");
    let of_another = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    assert!(
        matches!(
            of_another.as_slice(),
            [LiveFinding::AppOutboxOfAnotherInstallation { .. }]
        ),
        "{of_another:?}"
    );
    connection.pool.close();
    app.drop().await;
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
            LiveFinding::SeparateDatabaseIsEngineDatabase { .. }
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
        "the polling relay adds one connection on the server of the Perennial database"
    );
    connection.pool.close();
    app.drop().await;
    harness.teardown().await;
}

#[tokio::test]
async fn check_live_waiting_work_on_a_route_that_no_live_worker_serves() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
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
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };

    let unserved = route_findings_of(&fx, &inputs).await;
    let queue_id = fx.ids.queues["default"];
    insert_serving_worker(&client, fx.ids.worker_id, queue_id).await;
    let served = route_findings_of(&fx, &inputs).await;

    assert_eq!(unserved, [("default".to_owned(), ExecutionMode::Isolated)]);
    assert!(served.is_empty(), "{served:?}");
}

#[tokio::test]
async fn check_live_waiting_work_on_a_route_with_no_serving_capacity() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"m":2}"#.to_vec());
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
    let queue_id = fx.ids.queues["default"];
    insert_serving_worker(&client, fx.ids.worker_id, queue_id).await;
    // Mark all 2 isolated seats on the serving live worker as down -> NoCapacity.
    client
        .execute(
            "UPDATE perennial.perennial_worker_states SET seats_down = 2 WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("mark all seats down");

    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };

    let no_capacity: Vec<(String, ExecutionMode, usize)> =
        match check_live(&fx.core, StatementLog::Off, &inputs)
            .await
            .expect("the live check runs")
        {
            LiveCheckAnswer::Passed { .. } => Vec::new(),
            LiveCheckAnswer::Problems { findings, .. } => findings
                .into_iter()
                .filter_map(|finding| {
                    let LiveFinding::WaitingWorkOnRouteWithNoCapacity {
                        queue,
                        execution,
                        workers,
                    } = finding
                    else {
                        return None;
                    };
                    Some((queue, execution, workers))
                })
                .collect(),
        };

    assert_eq!(
        no_capacity,
        [("default".to_owned(), ExecutionMode::Isolated, 1)]
    );
}

/// The routes of the unserved-route findings of one live check.
async fn route_findings_of(
    fx: &TaskSendFixture,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<(String, ExecutionMode)> {
    match check_live(&fx.core, StatementLog::Off, inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings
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

/// The seats of a worker in a snapshot of a test.
struct SeatsOf {
    isolated: i32,
    shared_async: i32,
}

/// A snapshot of a live worker that serves `queue_id` with two isolated seats.
async fn insert_serving_worker(client: &tokio_postgres::Client, worker_id: i32, queue_id: i16) {
    let seats = SeatsOf {
        isolated: 2,
        shared_async: 0,
    };
    insert_snapshot(client, worker_id, queue_id, &seats).await;
}

/// A snapshot of a live worker that serves `queue_id` with `seats`.
async fn insert_snapshot(
    client: &tokio_postgres::Client,
    worker_id: i32,
    queue_id: i16,
    seats: &SeatsOf,
) {
    let queue_ids = vec![queue_id];
    let empty_i32: Vec<i32> = Vec::new();
    let empty_i16: Vec<i16> = Vec::new();
    client
        .execute(
            "INSERT INTO perennial.perennial_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 child_drain_started_at, child_drain_deadline, \
                 tasks_without_body, hostname, profile_name, app_databases_without_listen, \
                 app_databases_without_listen_since \
             ) VALUES ( \
                 $1, perennial.perennial_now(), perennial.perennial_now(), NULL, NULL, \
                 9001, NULL, 0, 0, 0, \
                 $5, $6, 0, 0, \
                 0, 0, 1, 1, $2, \
                 $3, $4, $4, $4, $4, \
                 '{}', '{}', \
                 $3, 'test-worker-host', NULL, '{}', '{}' \
             )",
            &[
                &worker_id,
                &queue_ids,
                &empty_i32,
                &empty_i16,
                &seats.isolated,
                &seats.shared_async,
            ],
        )
        .await
        .expect("insert the worker state snapshot");
}

/// The unserved routes that one live check of `harness` finds.
async fn unserved_routes_of(harness: &GraphTestHarness) -> Vec<(String, ExecutionMode)> {
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    run(harness, &request, &config, None, &[])
        .await
        .into_iter()
        .filter_map(|finding| {
            let LiveFinding::WaitingWorkOnUnservedRoute { queue, execution } = finding else {
                return None;
            };
            Some((queue, execution))
        })
        .collect()
}

/// A workflow run waits on the route of its wake-ups. After a loss with a
/// shared child, its next wake-up must run alone, on the `ISOLATED` route of its
/// version: a worker with shared children only never claims it, and the live
/// check says so. A worker with an isolated child serves that route.
#[tokio::test]
async fn check_live_a_waiting_wake_up_on_a_route_that_no_live_worker_serves() {
    let harness = GraphTestHarness::default_harness().await;
    let _run = harness.start_graph("wf.main", 1, b"{}").await;
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    let (worker_id, queue_id) = (harness.ids.worker_id, harness.ids.queues["default"]);
    let shared_only = SeatsOf {
        isolated: 0,
        shared_async: 4,
    };
    let isolated_only = SeatsOf {
        isolated: 1,
        shared_async: 0,
    };

    let with_no_worker = unserved_routes_of(&harness).await;
    insert_snapshot(&client, worker_id, queue_id, &shared_only).await;
    let with_shared_children = unserved_routes_of(&harness).await;
    let moved = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue w SET route_id = alone.route_id \
             FROM perennial.perennial_claim_routes declared \
             JOIN perennial.perennial_claim_routes alone \
               ON alone.kind = 2 AND alone.execution_mode = 1 \
              AND alone.workflow_version_id = declared.workflow_version_id \
              AND alone.queue_id = declared.queue_id \
             WHERE declared.route_id = w.route_id",
            &[],
        )
        .await
        .expect("the next wake-up of the run must run alone");
    let alone_with_shared_children = unserved_routes_of(&harness).await;
    insert_snapshot(&client, worker_id, queue_id, &isolated_only).await;
    let alone_with_an_isolated_child = unserved_routes_of(&harness).await;

    assert_eq!(moved, 1);
    let on_the_queue = |mode: ExecutionMode| vec![("default".to_owned(), mode)];
    assert_eq!(with_no_worker, on_the_queue(ExecutionMode::SharedAsync));
    assert!(with_shared_children.is_empty(), "{with_shared_children:?}");
    assert_eq!(
        alone_with_shared_children,
        on_the_queue(ExecutionMode::Isolated)
    );
    assert!(
        alone_with_an_isolated_child.is_empty(),
        "{alone_with_an_isolated_child:?}"
    );
    harness.teardown().await;
}

/// A run that sleeps keeps its entry in the wake-up queue until its time. No
/// worker can claim it before, so the entry is no waiting work of its route.
#[tokio::test]
async fn check_live_a_run_that_sleeps_needs_no_worker_that_serves_its_route() {
    let harness = GraphTestHarness::default_harness().await;
    let _run = harness.start_graph("wf.main", 1, b"{}").await;

    let due = unserved_routes_of(&harness).await;
    let moved = perennial_core_store::test_support::connect(harness.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = due_at + interval '1 day'",
            &[],
        )
        .await
        .expect("the run sleeps for a day");
    let asleep = unserved_routes_of(&harness).await;

    assert_eq!(moved, 1);
    assert_eq!(due, [("default".to_owned(), ExecutionMode::SharedAsync)]);
    assert!(asleep.is_empty(), "{asleep:?}");
    harness.teardown().await;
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
    config.batches_at_once = perennial_core_model::core::defaults::BATCHES_AT_ONCE_MAXIMUM;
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

// ---------------------------------------------------------------------------
// The producers of the live codes that had no finding.
// ---------------------------------------------------------------------------

use super::settings::findings_of_settings;
use super::SynchronousReplicationGap;
use crate::check::CheckText;
use perennial_core_durable::host::{
    StoredValueOwner, StoredValueTypeCheck, TypeMismatch, WorkflowCodeKey,
};
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind,
};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::ops::server_settings::StatementLimit;
use perennial_core_store::broker::ops::server_settings::{read_server_settings, ServerSettings};
use perennial_core_store::broker::ops::server_settings::{
    DefaultIsolation, IsolationNotReadCommitted, SynchronousCommit,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBuildContext, GraphBuilder, GraphChildNodeSpec,
};

fn standard_settings() -> ServerSettings {
    ServerSettings {
        standby_names: "standby".to_owned(),
        synchronous_commit: SynchronousCommit::On,
        default_isolation: DefaultIsolation::ReadCommitted,
        idle_timeout: Duration::from_secs(10),
        statement_limit: StatementLimit::SetForEachSession,
        core_settings: CoreSettings::Present,
    }
}

/// Only a client behind a transaction pooler, with no limit of the server, has the
/// finding: the core sets the limit on each other connection.
#[test]
fn a_server_that_ends_no_statement_has_a_finding_only_behind_a_transaction_pooler() {
    let ran = SessionSetup::Ran("SET a = 1".into());
    let shared = SessionSetup::SharedSession(CoreSettings::Present);
    let off = Duration::ZERO;
    let limit = Duration::from_secs(40);
    for (setup, of_the_server, found) in [
        (&ran, off, false),
        (&ran, limit, false),
        (&shared, off, true),
        (&shared, limit, false),
    ] {
        let settings = ServerSettings {
            statement_limit: StatementLimit::of(setup, of_the_server),
            ..standard_settings()
        };
        let findings = findings_of_settings(&settings, WakeUpTimeLimit::NoWorker);
        assert_eq!(
            matches!(findings.as_slice(), [LiveFinding::StatementTimeoutOff]),
            found,
            "{setup:?} {of_the_server:?}: {findings:?}"
        );
    }
}

/// A pooled session with a planner setting of the server has the finding, and one with the
/// settings of the core has none.
#[test]
fn a_pooled_session_without_a_planner_setting_of_the_core_has_a_finding() {
    let jit = OtherSetting {
        name: "jit",
        value: "on".to_owned(),
        source: "default".to_owned(),
    };
    let lacking = SessionSetup::SharedSession(CoreSettings::Lacking([jit.clone()].into()));
    let settings = ServerSettings {
        core_settings: lacking.core_settings(),
        ..standard_settings()
    };
    let findings = findings_of_settings(&settings, WakeUpTimeLimit::NoWorker);
    assert!(
        matches!(
            findings.as_slice(),
            [LiveFinding::PooledSessionLacksPlannerSettings { lacking }]
                if *lacking == [jit.clone()]
        ),
        "{findings:?}"
    );
    let none = findings_of_settings(&standard_settings(), WakeUpTimeLimit::NoWorker);
    assert!(none.is_empty(), "{none:?}");
}

/// The URLs alone decide this finding: a local server and a verified one have none.
#[test]
fn a_remote_server_that_no_connection_verifies_has_a_finding_for_its_url() {
    use crate::check::CheckProblemCode;

    let codes = |url: &str| -> Vec<(CheckProblemCode, String)> {
        super::servers::server_identity_findings(&config_of(url))
            .map(|finding| super::live_problems_of(&finding, &super::LiveSites::empty()))
            .map(|problem| (problem.code, problem.subject.as_str().to_owned()))
            .collect()
    };
    assert_eq!(codes("postgresql://u@127.0.0.1/d"), []);
    assert_eq!(
        codes("postgresql://u@db.example.com/d?sslmode=verify-full"),
        []
    );
    assert_eq!(
        codes("postgresql://u@db.example.com/d?sslmode=prefer"),
        [(
            CheckProblemCode::DatabaseServerIdentityNotVerified,
            "database URL".to_owned()
        )]
    );
}

#[test]
fn a_server_with_no_synchronous_standby_has_the_synchronous_replication_off_finding() {
    let none = ServerSettings {
        standby_names: String::new(),
        ..standard_settings()
    };
    assert!(matches!(
        findings_of_settings(&none, WakeUpTimeLimit::NoWorker).as_slice(),
        [LiveFinding::SynchronousReplicationOff {
            cause: SynchronousReplicationGap::NoStandbyNames
        }]
    ));
    assert!(findings_of_settings(&standard_settings(), WakeUpTimeLimit::NoWorker).is_empty());
}

/// Value columns with pglz are an advice, not a problem: the check does not
/// fail for them. The detail names the cause.
#[test]
fn value_columns_without_lz4_are_an_advice_that_names_the_cause() {
    use perennial_core_store::broker::ops::value_compression::{PglzCause, ValueCompression};
    let shown = |cause: PglzCause| {
        let finding = super::settings::compression_finding(ValueCompression::Pglz(cause))
            .expect("a finding of pglz");
        super::live_problems_of(&finding, &super::LiveSites::empty())
    };
    let server = shown(PglzCause::ServerHasNoLz4);
    let columns = shown(PglzCause::ColumnsWithoutLz4 { columns: 2 });

    for problem in [&server, &columns] {
        assert_eq!(
            problem.code,
            crate::check::CheckProblemCode::ValueCompressionWithoutLz4
        );
        assert_eq!(problem.severity, crate::check::CheckSeverity::Finding);
    }
    assert!(
        server
            .detail
            .as_str()
            .starts_with("this server is built without lz4: "),
        "{server:?}"
    );
    assert!(
        columns
            .detail
            .as_str()
            .starts_with("2 value columns of the Perennial schema"),
        "{columns:?}"
    );
    assert!(super::settings::compression_finding(ValueCompression::Lz4).is_none());
}

#[test]
fn each_default_isolation_that_is_not_read_committed_has_the_finding_with_its_level() {
    for (level, text) in [
        (
            IsolationNotReadCommitted::ReadUncommitted,
            "read uncommitted",
        ),
        (IsolationNotReadCommitted::RepeatableRead, "repeatable read"),
        (IsolationNotReadCommitted::Serializable, "serializable"),
    ] {
        let settings = ServerSettings {
            default_isolation: DefaultIsolation::Other(level),
            ..standard_settings()
        };
        let found = findings_of_settings(&settings, WakeUpTimeLimit::NoWorker);
        let [finding] = found.as_slice() else {
            panic!("expected one finding, got {found:?}");
        };
        let shown = super::live_problems_of(finding, &super::LiveSites::empty());
        assert_eq!(
            shown.code,
            crate::check::CheckProblemCode::ServerDefaultIsolationNotReadCommitted
        );
        assert_eq!(shown.severity, crate::check::CheckSeverity::Finding);
        assert!(
            shown
                .detail
                .as_str()
                .starts_with(&format!("default_transaction_isolation is {text}: ")),
            "{shown:?}"
        );
    }
}

/// The finding for the refused held calls names each code with its count, and it
/// blocks nothing.
#[test]
fn the_refused_held_calls_are_a_finding_with_the_count_of_each_code() {
    use perennial_core_model::events::{HeldCallReasonNotice, HeldCallRefusalNotice};
    use perennial_core_store::broker::ops::refused_calls::{RefusedCallCount, RefusedHeldCalls};
    let count = |refusal, calls| RefusedCallCount { refusal, calls };
    let finding = LiveFinding::HeldCallsRefused {
        refused: RefusedHeldCalls {
            window: Duration::from_secs(24 * 60 * 60),
            by_code: vec![
                count(
                    HeldCallRefusalNotice::Reason {
                        code: HeldCallReasonNotice::RunLimitFull,
                    },
                    3,
                ),
                count(
                    HeldCallRefusalNotice::Deploy {
                        code: perennial_core_model::catalog::DeployCode::TaskNotRegistered,
                    },
                    1,
                ),
            ],
        },
    };
    let shown = super::live_problems_of(&finding, &super::LiveSites::empty());
    assert_eq!(shown.code, crate::check::CheckProblemCode::HeldCallsRefused);
    assert_eq!(shown.severity, crate::check::CheckSeverity::Finding);
    assert_eq!(
        shown.detail.as_str(),
        "4 held calls were refused at their apply in the last 1440 minutes, and their runs were \
         not made: RUN_LIMIT_FULL 3, TASK_NOT_REGISTERED 1"
    );
}

/// The pool of the read sets READ COMMITTED on its own session, so the read must give the
/// level of a new session, not the one of its own.
#[tokio::test]
async fn the_default_isolation_is_read_past_the_level_that_the_pool_sets_on_its_session() {
    for (setting, expected) in [
        ("read committed", DefaultIsolation::ReadCommitted),
        (
            "repeatable read",
            DefaultIsolation::Other(IsolationNotReadCommitted::RepeatableRead),
        ),
        (
            "serializable",
            DefaultIsolation::Other(IsolationNotReadCommitted::Serializable),
        ),
    ] {
        let harness = GraphTestHarness::default_harness().await;
        let client = perennial_core_store::test_support::connect(harness.db.url()).await;
        let name: String = client
            .query_one("SELECT current_database()", &[])
            .await
            .expect("the database name")
            .get(0);
        client
            .execute(
                &format!(
                    "ALTER DATABASE \"{name}\" SET default_transaction_isolation = '{setting}'"
                ),
                &[],
            )
            .await
            .expect("set the level of the scratch database");
        let fresh = session_core_pool_for_test_url(harness.db.url(), 1);
        let read = read_server_settings(&fresh, StatementLog::Off)
            .await
            .expect("the settings are read");
        assert_eq!(read.default_isolation, expected, "{setting}");
        fresh.close();
        harness.teardown().await;
    }
}

#[test]
fn a_blank_standby_list_is_the_synchronous_replication_off_finding() {
    let blank = ServerSettings {
        standby_names: "  ".to_owned(),
        ..standard_settings()
    };
    assert!(matches!(
        findings_of_settings(&blank, WakeUpTimeLimit::NoWorker).as_slice(),
        [LiveFinding::SynchronousReplicationOff {
            cause: SynchronousReplicationGap::NoStandbyNames
        }]
    ));
}

#[test]
fn a_standby_that_a_commit_does_not_wait_for_is_the_synchronous_replication_off_finding() {
    for commit in [SynchronousCommit::Off, SynchronousCommit::Local] {
        let settings = ServerSettings {
            synchronous_commit: commit,
            ..standard_settings()
        };
        assert!(matches!(
            findings_of_settings(&settings, WakeUpTimeLimit::NoWorker).as_slice(),
            [LiveFinding::SynchronousReplicationOff {
                cause: SynchronousReplicationGap::CommitDoesNotWait { .. }
            }]
        ));
    }
    for commit in [
        SynchronousCommit::RemoteWrite,
        SynchronousCommit::On,
        SynchronousCommit::RemoteApply,
    ] {
        let settings = ServerSettings {
            synchronous_commit: commit,
            ..standard_settings()
        };
        assert!(findings_of_settings(&settings, WakeUpTimeLimit::NoWorker).is_empty());
    }
}

#[test]
fn an_idle_timeout_of_zero_has_the_idle_transaction_timeout_off_finding() {
    let off = ServerSettings {
        idle_timeout: Duration::ZERO,
        ..standard_settings()
    };
    let found = findings_of_settings(&off, WakeUpTimeLimit::OfWorker(Duration::from_secs(60)));
    assert!(matches!(
        found.as_slice(),
        [LiveFinding::IdleTransactionTimeoutOff]
    ));
}

#[test]
fn an_idle_timeout_not_below_the_wake_up_time_limit_has_its_finding() {
    let found = findings_of_settings(
        &standard_settings(),
        WakeUpTimeLimit::OfWorker(Duration::from_secs(10)),
    );
    assert!(matches!(
        found.as_slice(),
        [LiveFinding::IdleTransactionTimeoutNotBelowWakeUpTimeLimit { .. }]
    ));
    let below = findings_of_settings(
        &standard_settings(),
        WakeUpTimeLimit::OfWorker(Duration::from_secs(11)),
    );
    assert!(below.is_empty());
}

#[tokio::test]
async fn the_settings_read_from_the_server_are_the_settings_of_the_database() {
    let harness = GraphTestHarness::default_harness().await;
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    let name: String = client
        .query_one("SELECT current_database()", &[])
        .await
        .expect("the database name")
        .get(0);
    client
        .execute(
            &format!("ALTER DATABASE \"{name}\" SET idle_in_transaction_session_timeout = '30s'"),
            &[],
        )
        .await
        .expect("set the timeout of the scratch database");
    let fresh = session_core_pool_for_test_url(harness.db.url(), 1);
    let read = read_server_settings(&fresh, StatementLog::Off)
        .await
        .expect("the settings are read");
    assert_eq!(read.idle_timeout, Duration::from_secs(30));
    fresh.close();
    harness.teardown().await;
}

/// A registry of names that the harness does not register, so a test can
/// register it and change it.
fn own_registry() -> RegistrationRequest {
    declared(&["t.live", "t.live2"], &[("wf.live", &[])])
}

async fn register(harness: &GraphTestHarness, request: &RegistrationRequest) {
    let mut client = perennial_core_store::test_support::connect(harness.db.url()).await;
    register_worker(&mut client, request)
        .await
        .expect("the registration succeeds");
}

fn conflicts_of(findings: &[LiveFinding]) -> Vec<&RegistryConflict> {
    findings
        .iter()
        .filter_map(|finding| {
            let LiveFinding::RegistryConflict(conflict) = finding else {
                return None;
            };
            Some(conflict)
        })
        .collect()
}

fn limit(when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: "lim.live".to_owned(),
        initial_max_open: 3,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

#[tokio::test]
async fn a_changed_run_limit_is_the_run_limit_definition_conflict_of_the_registration() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut stored = own_registry();
    stored.run_limits = vec![limit(RunLimitWhenFull::Wait)];
    register(&harness, &stored).await;
    let same = run(&harness, &stored, &config, None, &[]).await;
    assert!(conflicts_of(&same).is_empty(), "{same:?}");
    let mut changed = stored.clone();
    changed.run_limits = vec![limit(RunLimitWhenFull::Refuse)];
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(
        matches!(
            conflicts_of(&found).as_slice(),
            [RegistryConflict::RunLimitDefinition {
                field: "when_full",
                ..
            }]
        ),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_task_that_binds_another_run_limit_is_the_task_run_limit_conflict() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut stored = own_registry();
    stored.run_limits = vec![limit(RunLimitWhenFull::Wait)];
    stored.tasks[0].set_run_limit(Some(
        perennial_core_model::core::declarations::RunLimitBinding {
            limit_name: "lim.live".to_owned(),
            scope: RunLimitScope::WholeLimit,
        },
    ));
    register(&harness, &stored).await;
    let same = run(&harness, &stored, &config, None, &[]).await;
    assert!(conflicts_of(&same).is_empty(), "{same:?}");
    let mut changed = stored.clone();
    changed.tasks[0].set_run_limit(None);
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(
        conflicts_of(&found)
            .iter()
            .any(|conflict| matches!(conflict, RegistryConflict::TaskRunLimit { .. })),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_changed_version_definition_is_the_version_definition_conflict() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let stored = own_registry();
    register(&harness, &stored).await;
    let same = run(&harness, &stored, &config, None, &[]).await;
    assert!(conflicts_of(&same).is_empty(), "{same:?}");
    let mut changed = stored.clone();
    changed.workflow_versions[0].wake_up_priority = 60;
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(
        conflicts_of(&found).iter().any(|conflict| matches!(
            conflict,
            RegistryConflict::VersionDefinition {
                field: "wake_up_priority",
                ..
            }
        )),
        "{found:?}"
    );
    harness.teardown().await;
}

fn end_hook(task: &str, deadline: EndHookDeadline) -> HookTargetSpec {
    HookTargetSpec::Task {
        task_name: task.to_owned(),
        deadline,
    }
}

/// The names of [`own_registry`] with the durable function `dur.live`: two steps,
/// one observed workflow and two end hooks.
fn registry_with_a_durable_function() -> RegistrationRequest {
    let mut request = declared(
        &["t.live", "t.live2"],
        &[("wf.live", &[]), ("dur.live", &[])],
    );
    request.workflows[1].form = WorkflowForm::DurableFunction;
    let version = &mut request.workflow_versions[1];
    version.body = test_durable_body();
    *version.observed_definitions_mut() = vec![WaitTarget::Workflow("wf.live".to_owned())];
    version.step_definitions = task_steps(&["t.live", "t.live2"]);
    version.run_hooks = ["t.live", "t.live2"]
        .map(|task| end_hook(task, EndHookDeadline::NoDeadline))
        .to_vec();
    request
}

/// The field of the refusal of a registration of `request`, which writes nothing;
/// `form` for another form of a workflow.
async fn refused_field(harness: &GraphTestHarness, request: &RegistrationRequest) -> &'static str {
    let mut client = perennial_core_store::test_support::connect(harness.db.url()).await;
    match register_worker(&mut client, request).await {
        Err(RegistrationError::VersionDefinitionConflict { field, .. }) => field,
        Err(RegistrationError::WorkflowFormConflict { .. }) => "form",
        Err(other) => panic!("another refusal than of a definition: {other}"),
        Ok(ids) => panic!("worker {} registered the changed build", ids.worker_id),
    }
}

/// The fields of the workflow conflicts that the live check of `request` finds.
async fn conflict_fields(
    harness: &GraphTestHarness,
    request: &RegistrationRequest,
) -> Vec<&'static str> {
    let config = config_of(harness.db.url());
    let found = run(harness, request, &config, None, &[]).await;
    conflicts_of(&found)
        .into_iter()
        .map(|conflict| match conflict {
            RegistryConflict::VersionDefinition { field, .. } => *field,
            RegistryConflict::WorkflowForm { .. } => "form",
            other @ (RegistryConflict::RunLimitDefinition { .. }
            | RegistryConflict::TaskRunLimit { .. }
            | RegistryConflict::ScheduleNameOwnedByData { .. }
            | RegistryConflict::ScheduleNameOwnedByOtherSet { .. }
            | RegistryConflict::EndHookTargetMaximum { .. }) => {
                panic!("another conflict than of a workflow: {other:?}")
            }
        })
        .collect()
}

/// A change of a build, in words, and how to make it.
type BuildChange = (&'static str, fn(&mut RegistrationRequest));

/// Each change of the registered build is refused at the start of each worker on
/// `field`, and the live check says the same before the deploy.
async fn assert_live_check_finds_what_a_start_refuses(changes: &[BuildChange], field: &str) {
    let harness = GraphTestHarness::default_harness().await;
    let stored = registry_with_a_durable_function();
    register(&harness, &stored).await;
    for (what, change) in changes {
        let mut changed = stored.clone();
        change(&mut changed);
        assert_eq!(conflict_fields(&harness, &changed).await, [field], "{what}");
        assert_eq!(refused_field(&harness, &changed).await, field, "{what}");
    }
    harness.teardown().await;
}

#[tokio::test]
async fn changed_steps_and_observed_runs_of_a_version_are_the_conflict_of_a_worker_start() {
    let changes: [BuildChange; 5] = [
        ("one step less", |build| {
            build.workflow_versions[1].step_definitions = task_steps(&["t.live"]);
        }),
        ("a step of a new task", |build| {
            let mut sent = build.tasks[0].clone();
            sent.name = "t.live3".to_owned();
            build.tasks.push(sent);
            build.workflow_versions[1].step_definitions =
                task_steps(&["t.live", "t.live2", "t.live3"]);
        }),
        ("a child instead of a step", |build| {
            build.workflow_versions[1].step_definitions[1] =
                WaitTarget::Workflow("wf.live".to_owned());
        }),
        ("no observed workflow", |build| {
            build.workflow_versions[1]
                .observed_definitions_mut()
                .clear();
        }),
        ("a step less of a graph", |build| {
            let _step = build.workflow_versions[0].step_definitions.pop();
        }),
    ];
    assert_live_check_finds_what_a_start_refuses(&changes, "wait_edges").await;
}

#[tokio::test]
async fn changed_end_hooks_of_a_version_are_the_conflict_of_a_worker_start() {
    let changes: [BuildChange; 4] = [
        ("no hook", |build| {
            build.workflow_versions[1].run_hooks.clear();
        }),
        ("the hooks in the other order", |build| {
            build.workflow_versions[1].run_hooks.reverse();
        }),
        ("a hook with a deadline", |build| {
            build.workflow_versions[1].run_hooks[1] = end_hook(
                "t.live2",
                EndHookDeadline::AfterEnd(Duration::from_secs(120)),
            );
        }),
        ("a hook of a graph that had none", |build| {
            build.workflow_versions[0]
                .run_hooks
                .push(end_hook("t.live", EndHookDeadline::NoDeadline));
        }),
    ];
    assert_live_check_finds_what_a_start_refuses(&changes, "hook_target_ids").await;
}

/// The form belongs to the workflow: a new version number does not change it.
#[tokio::test]
async fn another_form_of_a_workflow_is_the_conflict_of_a_worker_start() {
    let changes: [BuildChange; 3] = [
        ("a graph as a durable function", |build| {
            build.workflows[0].form = WorkflowForm::DurableFunction;
            build.workflow_versions[0].body = test_durable_body();
        }),
        ("a graph as a durable function of a new version", |build| {
            build.workflows[0].form = WorkflowForm::DurableFunction;
            build.workflow_versions[0].body = test_durable_body();
            build.workflow_versions[0].version = 2;
        }),
        ("a durable function as a graph of a new version", |build| {
            build.workflows[1].form = WorkflowForm::Graph;
            build.workflow_versions[1].body = WorkflowVersionBody::Graph;
            build.workflow_versions[1].version = 2;
        }),
    ];
    assert_live_check_finds_what_a_start_refuses(&changes, "form").await;
}

/// The other side: what a worker start accepts is no conflict. The definition
/// lists have no order and no repeats, and a new version number may change all.
#[tokio::test]
async fn a_build_that_a_worker_start_accepts_has_no_registry_conflict() {
    let harness = GraphTestHarness::default_harness().await;
    let stored = registry_with_a_durable_function();
    register(&harness, &stored).await;
    let mut other_order = stored.clone();
    other_order.workflow_versions[1].step_definitions =
        task_steps(&["t.live2", "t.live", "t.live2"]);
    let mut new_version = stored.clone();
    let mut second = stored.workflow_versions[1].clone();
    second.version = 2;
    second.step_definitions = task_steps(&["t.live"]);
    second.run_hooks = vec![end_hook("t.live2", EndHookDeadline::NoDeadline)];
    second.observed_definitions_mut().clear();
    new_version.workflow_versions.push(second);

    for accepted in [&stored, &other_order, &new_version] {
        let found = conflict_fields(&harness, accepted).await;
        assert!(found.is_empty(), "{found:?}");
        register(&harness, accepted).await;
    }
    harness.teardown().await;
}

fn code_schedule(name: &str, retention: RetentionClassDeclaration) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: "t.live".to_owned(),
            priority: None,
            deadline_after: None,
            retention: retention.kind,
        },
        pattern: perennial_core_model::core::SchedulePattern::Interval(
            perennial_core_model::core::IntervalSchedule {
                every: std::time::Duration::from_secs(60),
            },
        ),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: b"{}".to_vec(),
    }
}

use perennial_core_model::core::declarations::{CodeScheduleDeclaration, ScheduleTargetSpec};

fn task_retention() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    }
}

#[tokio::test]
async fn a_code_schedule_with_the_name_of_a_data_schedule_is_schedule_name_owned_by_data() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut stored = own_registry();
    stored.retention_classes.push(task_retention());
    stored.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![code_schedule("sched.live", task_retention())],
    );
    register(&harness, &stored).await;
    let code_owned = run(&harness, &stored, &config, None, &[]).await;
    assert!(conflicts_of(&code_owned).is_empty(), "{code_owned:?}");
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    client
        .batch_execute(
            "SET session_replication_role = replica; \
             UPDATE perennial.perennial_schedule_definitions \
             SET owner = 2, schedule_set = NULL, command_id = gen_random_uuid();",
        )
        .await
        .expect("hand the schedule to data");
    let found = run(&harness, &stored, &config, None, &[]).await;
    assert!(
        conflicts_of(&found)
            .iter()
            .any(|conflict| matches!(conflict, RegistryConflict::ScheduleNameOwnedByData { .. })),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_code_schedule_of_another_set_is_schedule_name_owned_by_other_set() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut stored = own_registry();
    stored.retention_classes.push(task_retention());
    stored.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![code_schedule("sched.live", task_retention())],
    );
    register(&harness, &stored).await;
    let mut other_set = stored.clone();
    let perennial_core_model::core::declarations::CodeSchedules::Set(set) =
        &mut other_set.code_schedules
    else {
        panic!("the request has a set");
    };
    set.name = "other".to_owned();
    let found = run(&harness, &other_set, &config, None, &[]).await;
    assert!(
        conflicts_of(&found).iter().any(|conflict| matches!(
            conflict,
            RegistryConflict::ScheduleNameOwnedByOtherSet { schedule, declared_set, owner_set }
                if schedule == "sched.live" && declared_set == "other" && owner_set == "test-set"
        )),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn hook_target_rows_at_the_maximum_make_the_end_hook_target_maximum_finding() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let stored = own_registry();
    register(&harness, &stored).await;
    let below = run(&harness, &stored, &config, None, &[]).await;
    assert!(conflicts_of(&below).is_empty(), "{below:?}");
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_hook_targets \
                 (hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, deadline_kind) \
             SELECT nextval('perennial.perennial_hook_target_id'), \
                    (SELECT min(task_name_id) FROM perennial.perennial_task_names), NULL, \
                    n * interval '1 microsecond', 1, 1 \
             FROM generate_series(1, 100001) AS n",
            &[],
        )
        .await
        .expect("fill the hook targets");
    let found = run(&harness, &stored, &config, None, &[]).await;
    assert!(
        conflicts_of(&found)
            .iter()
            .any(|conflict| matches!(conflict, RegistryConflict::EndHookTargetMaximum { .. })),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_live_worker_with_another_task_mode_is_workers_disagree_on_task_mode() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let stored = own_registry();
    register(&harness, &stored).await;
    let same = run(&harness, &stored, &config, None, &[]).await;
    assert!(
        !same.iter().any(|finding| matches!(
            finding,
            LiveFinding::WorkersDisagreeOnTaskMode { .. }
                | LiveFinding::WorkersDisagreeOnTaskQueueOrOptions { .. }
                | LiveFinding::WorkersDisagreeOnClusterSettings { .. }
        )),
        "{same:?}"
    );
    let mut changed = stored.clone();
    changed.tasks[0].set_execution_mode(ExecutionMode::Isolated);
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(
        found
            .iter()
            .any(|finding| matches!(finding, LiveFinding::WorkersDisagreeOnTaskMode { .. })),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_live_worker_with_other_task_options_is_workers_disagree_on_task_queue_or_options() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let stored = own_registry();
    register(&harness, &stored).await;
    let mut changed = stored.clone();
    changed.tasks[0].options = TaskOptionsSpec::from_encoded(b"{\"x\":1}".to_vec());
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(
        found.iter().any(|finding| matches!(
            finding,
            LiveFinding::WorkersDisagreeOnTaskQueueOrOptions {
                options_differ: true,
                ..
            }
        )),
        "{found:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_live_worker_with_other_cluster_settings_is_workers_disagree_on_cluster_settings() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let stored = own_registry();
    register(&harness, &stored).await;
    let mut changed = stored.clone();
    changed.cluster_settings.batches_at_once = 9;
    let found = run(&harness, &changed, &config, None, &[]).await;
    assert!(found.iter().any(|finding| matches!(
        finding,
        LiveFinding::WorkersDisagreeOnClusterSettings { fields, .. } if fields == &vec!["batches_at_once"]
    )), "{found:?}");
    harness.teardown().await;
}

#[tokio::test]
async fn the_largest_storable_value_and_its_number_of_bytes_are_two_settings_of_the_cluster() {
    use perennial_core_model::core::declarations::StoredValueLimitDeclaration;
    use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut largest = own_registry();
    largest.cluster_settings.stored_value_limit = StoredValueLimitDeclaration::LargestStorable;
    register(&harness, &largest).await;
    let mut in_bytes = largest.clone();
    in_bytes.cluster_settings.stored_value_limit =
        StoredValueLimitDeclaration::AtMostBytes(STORED_VALUE_MAXIMUM as i64);
    let fields_that_differ = |found: Vec<LiveFinding>| {
        found.into_iter().find_map(|finding| {
            if let LiveFinding::WorkersDisagreeOnClusterSettings { fields, .. } = finding {
                Some(fields)
            } else {
                None
            }
        })
    };
    let same = run(&harness, &largest, &config, None, &[]).await;
    assert_eq!(fields_that_differ(same), None);
    let other = run(&harness, &in_bytes, &config, None, &[]).await;
    assert_eq!(fields_that_differ(other), Some(vec!["stored_value_limit"]));
    harness.teardown().await;
}

#[tokio::test]
async fn a_killed_child_whose_exit_nobody_saw_is_child_process_exit_not_seen() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let before = findings_of(&fx, &inputs).await;
    assert!(!before
        .iter()
        .any(|f| matches!(f, LiveFinding::ChildProcessExitNotSeen { .. })));
    insert_serving_worker(&client, fx.ids.worker_id, fx.ids.queues["default"]).await;
    client
        .execute(
            "UPDATE perennial.perennial_worker_states SET child_process_count = 1, \
             child_pids = ARRAY[4242]::int4[], child_modes = ARRAY[2]::int2[], \
             child_states = ARRAY[3]::int2[], child_occupants = ARRAY[0]::int2[], \
             child_stuck = ARRAY[0]::int2[]",
            &[],
        )
        .await
        .expect("a killed child in the snapshot");
    let after = findings_of(&fx, &inputs).await;
    assert!(
        after.iter().any(|f| matches!(
            f,
            LiveFinding::ChildProcessExitNotSeen {
                child_pid: 4242,
                ..
            }
        )),
        "{after:?}"
    );
}

/// A relay without its LISTEN on a live worker is a finding that names the app
/// database and the worker. The same snapshot of a worker that is declared dead
/// gives none.
#[tokio::test]
async fn a_relay_without_its_listen_on_a_live_worker_is_app_database_relay_without_listen() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let without_listen = |findings: &[LiveFinding]| -> Vec<(i32, String)> {
        findings
            .iter()
            .filter_map(|finding| {
                let LiveFinding::AppDatabaseRelayWithoutListen {
                    worker_id,
                    database,
                    since,
                } = finding
                else {
                    return None;
                };
                Some((*worker_id, format!("{database} {}", since.format("%H:%M"))))
            })
            .collect()
    };
    insert_serving_worker(&client, fx.ids.worker_id, fx.ids.queues["default"]).await;
    assert!(without_listen(&findings_of(&fx, &inputs).await).is_empty());
    client
        .execute(
            "UPDATE perennial.perennial_worker_states SET app_databases_without_listen = '{billing,orders}', \
             app_databases_without_listen_since = '{2027-01-15 08:00:00+00,2027-01-15 08:01:00+00}'",
            &[],
        )
        .await
        .expect("two relays without a LISTEN in the snapshot");
    let worker = fx.ids.worker_id;
    assert_eq!(
        without_listen(&findings_of(&fx, &inputs).await),
        [
            (worker, "billing 08:00".to_owned()),
            (worker, "orders 08:01".to_owned())
        ]
    );
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
            &[&worker],
        )
        .await
        .expect("declare the worker dead");
    assert!(without_listen(&findings_of(&fx, &inputs).await).is_empty());
}

async fn findings_of(fx: &TaskSendFixture, inputs: &LiveCheckInputs<'_>) -> Vec<LiveFinding> {
    match check_live(&fx.core, StatementLog::Off, inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings,
    }
}

pub(crate) async fn send_plain_task(fx: &TaskSendFixture) -> uuid::Uuid {
    send_run_of(fx, "plain_task").await
}

async fn send_run_of(fx: &TaskSendFixture, task_name: &str) -> uuid::Uuid {
    let item = TaskSendItem::new(task_name, fx.period_14d_class, br#"{"m":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = send_task(
        &fx.core,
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
    task_run_id
}

/// A shared task that the engine found, and one that an operator set, are findings with their
/// cause. A task on test and a task that shares a process are none.
#[tokio::test]
async fn a_shared_task_that_runs_alone_is_a_finding_with_its_cause() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let request = declared(&[], &[]);
    let config = config_of(fx.pool.url());
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let alone_in = |findings: Vec<LiveFinding>| -> Vec<(String, AloneBecause)> {
        findings
            .into_iter()
            .filter_map(|finding| {
                let LiveFinding::TaskRunsAlone { task, because, .. } = finding else {
                    return None;
                };
                Some((task, because))
            })
            .collect()
    };
    client
        .batch_execute(
            "UPDATE perennial.perennial_task_names \
             SET execution_mode = 2, placement = 2, tests_owed = 1, incident_streak = 1, \
                 placed_at = perennial.perennial_now() \
             WHERE name = 'plain_task'",
        )
        .await
        .expect("a task on test");
    assert_eq!(alone_in(findings_of(&fx, &inputs).await), []);

    let run = uuid::Uuid::from_u128(7);
    client
        .batch_execute(&format!(
            "UPDATE perennial.perennial_task_names \
             SET placement = 3, tests_owed = 0, found_by = 1, found_in_task_run_id = '{run}' \
             WHERE name = 'plain_task'; \
             UPDATE perennial.perennial_task_names \
             SET execution_mode = 2, placement = 4, placed_reason = 'by hand', \
                 placed_at = perennial.perennial_now() \
             WHERE name = 'retrying_task'"
        ))
        .await
        .expect("two tasks that run alone");
    assert_eq!(
        alone_in(findings_of(&fx, &inputs).await),
        [
            (
                "plain_task".to_owned(),
                AloneBecause::Found {
                    by: FoundBy::CrashedAlone,
                    run
                }
            ),
            (
                "retrying_task".to_owned(),
                AloneBecause::SetByOperator {
                    reason: "by hand".to_owned()
                }
            ),
        ]
    );
}

#[tokio::test]
async fn waiting_task_runs_of_a_task_that_a_dead_worker_registered_are_task_runs_without_live_worker(
) {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let _task_run_id = send_plain_task(&fx).await;
    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let live = findings_of(&fx, &inputs).await;
    assert!(!live
        .iter()
        .any(|f| matches!(f, LiveFinding::TaskRunsWithoutLiveWorker { .. })));
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = alive_at WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    let dead = findings_of(&fx, &inputs).await;
    assert!(
        dead.iter().any(|f| matches!(
            f,
            LiveFinding::TaskRunsWithoutLiveWorker { task_runs: 1, .. }
        )),
        "{dead:?}"
    );
}

#[tokio::test]
async fn waiting_task_runs_of_a_task_that_a_stopped_worker_registered_are_task_runs_without_live_worker(
) {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let _task_run_id = send_plain_task(&fx).await;
    let config = config_of(fx.pool.url());
    let request = declared(&[], &[]);
    let inputs = LiveCheckInputs {
        declared: &request,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let live = findings_of(&fx, &inputs).await;
    assert!(!live
        .iter()
        .any(|f| matches!(f, LiveFinding::TaskRunsWithoutLiveWorker { .. })));
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = alive_at WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("stop the worker");
    let stopped = findings_of(&fx, &inputs).await;
    assert!(
        stopped.iter().any(|f| matches!(
            f,
            LiveFinding::TaskRunsWithoutLiveWorker { task_runs: 1, .. }
        )),
        "{stopped:?}"
    );
}

/// The worker that registered the task last stops, and another live worker has
/// the task too. The registry refresh of that worker makes it the registrant.
#[tokio::test]
async fn waiting_task_runs_of_a_task_that_another_live_worker_has_are_no_finding_after_its_refresh()
{
    let fx = TaskSendFixture::new().await;
    let mut client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let _task_run_id = send_plain_task(&fx).await;
    let request = declared(&["plain_task"], &[]);
    let last = register_worker(&mut client, &request)
        .await
        .expect("register the task again")
        .worker_id;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = alive_at WHERE worker_id = $1",
            &[&last],
        )
        .await
        .expect("stop the last registrant");

    let bound = Duration::from_secs(30);
    let registration =
        perennial_core_store::test_support::registries::registration_on(&client, fx.ids.worker_id)
            .await;
    let done = do_registry_duty(&mut client, bound, registration, &request, None)
        .await
        .expect("the refresh of the worker that serves on");

    assert!(
        matches!(
            done,
            RefreshDone::Done {
                rows: WrittenRows::WholeDeclaration,
                ..
            }
        ),
        "{done:?}"
    );
    let config = config_of(fx.pool.url());
    let host = empty_host();
    let findings = findings_of(&fx, &inputs_with(&request, &config, &host)).await;
    assert!(
        !findings
            .iter()
            .any(|finding| matches!(finding, LiveFinding::TaskRunsWithoutLiveWorker { .. })),
        "{findings:?}"
    );
}

/// A deploy changes the mode of a task while a run of it waits. The worker of
/// the later build serves the queue of the task and has seats of the old mode.
/// It claims the route on which the run waits, or the live check reports that
/// route: a run that waits for ever is not silent.
#[tokio::test]
async fn a_waiting_run_on_a_route_that_no_live_worker_claims_is_a_finding() {
    let fx = TaskSendFixture::new().await;
    let mut client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let run = send_run_of(&fx, "shared_task").await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = alive_at WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("stop the worker of the old build");
    let mut request = declared(&["shared_task"], &[]);
    request.queues.push(QueueDeclaration {
        name: "default".to_owned(),
        priority: 50,
        permit_limit: None,
        stripe_count: None,
    });
    for task in &mut request.tasks {
        task.placement = TaskPlacement::Queued {
            queue_name: "default".to_owned(),
            execution_mode: ExecutionMode::Isolated,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        };
    }
    let later = register_worker(&mut client, &request)
        .await
        .expect("the later build registers");
    let seats = SeatsOf {
        isolated: 2,
        shared_async: 4,
    };
    insert_snapshot(&client, later.worker_id, later.queues["default"], &seats).await;

    let config = config_of(fx.pool.url());
    let host = empty_host();
    let reported = route_findings_of(&fx, &inputs_with(&request, &config, &host)).await;

    let waits_on: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run")
        .get(0);
    let claimed = later
        .attempt_routes
        .values()
        .any(|route_id| *route_id == waits_on);
    assert!(
        claimed || reported == [("default".to_owned(), ExecutionMode::SharedAsync)],
        "no live worker claims the route, and the live check reports {reported:?}"
    );
}

fn inputs_with<'a>(
    request: &'a RegistrationRequest,
    config: &'a AppConfig,
    host: &'a AppCode,
) -> LiveCheckInputs<'a> {
    LiveCheckInputs {
        declared: request,
        config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host,
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    }
}

struct RejectsEvery;

impl StoredValueTypeCheck for RejectsEvery {
    fn check(&self, _stored: &[u8]) -> Result<(), TypeMismatch> {
        Err(TypeMismatch {
            detail: CheckText::new("the type changed"),
        })
    }
}

fn host_with(
    owner: StoredValueOwner,
    graphs: Vec<(WorkflowCodeKey, Arc<dyn GraphBuilder>)>,
) -> AppCode {
    let mut value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>> =
        BTreeMap::new();
    value_types.insert(owner, Arc::new(RejectsEvery));
    let mut workflows = WorkflowCode::new();
    for (key, builder) in graphs {
        workflows
            .register_graph(&key, builder)
            .expect("a graph builder");
    }
    AppCode::new(AppCodeParts {
        tasks: perennial_core_model::core::TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows,
        value_types,
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

use std::sync::Arc;

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a short name")
}

#[tokio::test]
async fn a_stored_outcome_that_the_type_rejects_is_stored_outcome_type_changed() {
    let fx = TaskSendFixture::new().await;
    let task_run_id = send_plain_task(&fx).await;
    fx.end_task_run_completed(task_run_id, fx.period_14d_class)
        .await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = $1::bytea WHERE result IS NOT NULL",
            &[&vec![perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN, b'1']],
        )
        .await
        .expect("store a plain result");
    let config = config_of(fx.pool.url());
    let request = declared(&["plain_task"], &[]);
    let accepting = empty_host();
    let rejecting = host_with(StoredValueOwner::TaskOutcome(name("plain_task")), vec![]);
    let ok = findings_of(&fx, &inputs_with(&request, &config, &accepting)).await;
    assert!(
        !ok.iter()
            .any(|f| matches!(f, LiveFinding::StoredOutcomeTypeChanged { .. })),
        "{ok:?}"
    );
    let changed = findings_of(&fx, &inputs_with(&request, &config, &rejecting)).await;
    assert!(
        changed
            .iter()
            .any(|f| matches!(f, LiveFinding::StoredOutcomeTypeChanged { .. })),
        "{changed:?}"
    );
}

/// The body of `dur.step`: one queued step `t.a`, then the end.
fn one_step_body(
    ctx: &mut perennial_core_durable::durable::DurableContext,
) -> perennial_core_durable::durable_test_support::graph_harness::DurableBodyFuture<'_> {
    Box::pin(async move {
        let _ = ctx
            .run_task(perennial_core_durable::durable::DurableTaskRequest::new(
                "t.a",
                b"{\"a\":1}".to_vec(),
            ))
            .await?;
        Ok(perennial_core_durable::durable::DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// The registry of `dur.step`, a durable function with one step of `t.a`.
async fn durable_step_harness() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.step")
    }
    .with_step_definitions(vec![WaitTarget::Task("t.a".to_owned())]);
    GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await
}

/// Starts a run of `dur.step` and ends its step: the outcome of the step is
/// stored, and the run is open.
async fn open_run_with_an_ended_step(h: &mut GraphTestHarness) {
    use perennial_core_durable::durable::DurableTurnOutcome;
    use perennial_core_durable::durable_test_support::graph_harness::TaskHandlerOutcome;
    let output = || TaskHandlerOutcome::ok_json(&serde_json::json!({"a": 1}));
    h.on_task("t.a", move |_| output());
    let _run = h.start_graph("dur.step", 1, b"{}").await;
    let first = h.durable_turn_of("dur.step", one_step_body).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step task is due");
    h.finish_running_attempt(&running, output(), None).await;
}

/// Runs the next wake-up of a run of `dur.step`, which ends it.
async fn end_the_durable_run(h: &GraphTestHarness) {
    use perennial_core_durable::durable::DurableTurnOutcome;
    let last = h.durable_turn_of("dur.step", one_step_body).await;
    assert!(matches!(last.outcome, DurableTurnOutcome::Completed { .. }));
}

/// A database with `runs` completed runs of the durable function `dur.step`,
/// each with one stored step outcome and one stored run outcome.
async fn completed_durable_step_runs(runs: usize) -> GraphTestHarness {
    let mut h = durable_step_harness().await;
    for _ in 0..runs {
        open_run_with_an_ended_step(&mut h).await;
        end_the_durable_run(&h).await;
    }
    h
}

fn durable_step_registration_request() -> RegistrationRequest {
    let mut request = declared(&["t.a"], &[("dur.step", &[])]);
    request.workflows[0].form = WorkflowForm::DurableFunction;
    request.workflow_versions[0].body = WorkflowVersionBody::DurableFunction {
        segment_limit: perennial_core_model::core::declarations::TEST_DURABLE_SEGMENT_STEPS,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    };
    request.workflow_versions[0].step_definitions = vec![WaitTarget::Task("t.a".to_owned())];
    request
}

async fn assert_durable_step_outcome_type_finding(
    h: &GraphTestHarness,
    request: &RegistrationRequest,
    config: &AppConfig,
    host: &AppCode,
    wanted: bool,
) {
    let inputs = inputs_with(request, config, host);
    let findings = match check_live(&h.pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings,
    };
    let changed: Vec<_> = findings
        .iter()
        .filter(|finding| matches!(finding, LiveFinding::StoredOutcomeTypeChanged { .. }))
        .collect();
    assert_eq!(!changed.is_empty(), wanted, "{findings:?}");
    if let Some(finding) = changed.first() {
        let problem = super::live_problems_of(finding, &super::LiveSites::empty());
        assert_eq!(
            problem.subject.as_str(),
            "workflow dur.step version 1 step t.a"
        );
        assert_eq!(
            problem.code,
            crate::check::CheckProblemCode::StoredOutcomeTypeChanged
        );
    }
}

#[tokio::test]
async fn a_stored_durable_step_outcome_that_the_step_type_rejects_is_stored_outcome_type_changed() {
    let h = completed_durable_step_runs(1).await;
    let config = config_of(h.db.url());
    let request = durable_step_registration_request();
    let owner = StoredValueOwner::DurableStepOutcome {
        function: name("dur.step"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("version"),
        step: name("t.a"),
    };
    let accepting = empty_host();
    let rejecting = host_with(owner, vec![]);
    assert_durable_step_outcome_type_finding(&h, &request, &config, &accepting, false).await;
    assert_durable_step_outcome_type_finding(&h, &request, &config, &rejecting, true).await;
    h.teardown().await;
}

/// How many stored outcomes a check with a sample of `sample` values judged:
/// `host` rejects every one, and each rejected outcome is one finding.
async fn judged_outcomes(
    pool: &CorePool,
    request: &RegistrationRequest,
    config: &AppConfig,
    host: &AppCode,
    sample: usize,
) -> usize {
    let inputs = LiveCheckInputs {
        sample: DecodeSample::new(sample).expect("a sample"),
        ..inputs_with(request, config, host)
    };
    let findings = match check_live(pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings,
    };
    findings
        .iter()
        .filter(|finding| matches!(finding, LiveFinding::StoredOutcomeTypeChanged { .. }))
        .count()
}

/// The scan of the stored outcomes is bounded: of three stored outcomes, a
/// sample of two judges two, for a task.
#[tokio::test]
async fn the_type_check_of_stored_task_outcomes_judges_at_most_the_sample() {
    let fx = TaskSendFixture::new().await;
    for _ in 0..3 {
        let task_run_id = send_plain_task(&fx).await;
        fx.end_task_run_completed(task_run_id, fx.period_14d_class)
            .await;
    }
    let stored = perennial_core_store::test_support::connect(fx.pool.url())
        .await
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = $1::bytea WHERE result IS NOT NULL",
            &[&vec![perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN, b'1']],
        )
        .await
        .expect("store plain results");
    assert_eq!(stored, 3, "three task outcomes are stored");
    let config = config_of(fx.pool.url());
    let request = declared(&["plain_task"], &[]);
    let host = host_with(StoredValueOwner::TaskOutcome(name("plain_task")), vec![]);

    assert_eq!(
        judged_outcomes(&fx.core, &request, &config, &host, 2).await,
        2
    );
    assert_eq!(
        judged_outcomes(&fx.core, &request, &config, &host, 10).await,
        3
    );
}

/// The same bound for the outcomes of a durable function: of its steps, and of
/// its runs.
#[tokio::test]
async fn the_type_check_of_stored_durable_outcomes_judges_at_most_the_sample() {
    let h = completed_durable_step_runs(3).await;
    let config = config_of(h.db.url());
    let request = durable_step_registration_request();
    let version =
        perennial_core_model::core::workflow::WorkflowVersionNumber::new(1).expect("version");
    let owners = [
        StoredValueOwner::DurableStepOutcome {
            function: name("dur.step"),
            version,
            step: name("t.a"),
        },
        StoredValueOwner::WorkflowOutcome {
            name: name("dur.step"),
            version,
        },
    ];
    for owner in owners {
        let host = host_with(owner.clone(), vec![]);
        assert_eq!(
            judged_outcomes(&h.pool, &request, &config, &host, 2).await,
            2,
            "{owner:?}"
        );
        assert_eq!(
            judged_outcomes(&h.pool, &request, &config, &host, 10).await,
            3,
            "{owner:?}"
        );
    }
    h.teardown().await;
}

async fn schedule_input_finding_found(
    harness: &GraphTestHarness,
    stored: &RegistrationRequest,
    host: &AppCode,
) -> bool {
    let config = config_of(harness.db.url());
    let inputs = LiveCheckInputs {
        declared: stored,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host,
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let answer = check_live(&harness.pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs");
    matches!(
        answer,
        LiveCheckAnswer::Problems { findings: ref list, .. }
            if list
                .iter()
                .any(|f| matches!(f, LiveFinding::ScheduleStoredInputDoesNotFit { .. }))
    )
}

#[tokio::test]
async fn a_stored_data_schedule_input_that_the_target_type_rejects_is_schedule_stored_input_does_not_fit(
) {
    let harness = GraphTestHarness::default_harness().await;
    let mut stored = own_registry();
    stored.retention_classes.push(task_retention());
    stored.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![code_schedule("sched.input", task_retention())],
    );
    register(&harness, &stored).await;
    let accepting = empty_host();
    let rejecting = host_with(StoredValueOwner::TaskInput(name("t.live")), vec![]);
    assert!(
        !schedule_input_finding_found(&harness, &stored, &rejecting).await,
        "a schedule of code is written again by the registration: it is not read"
    );
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    client
        .batch_execute(
            "SET session_replication_role = replica; \
             UPDATE perennial.perennial_schedule_definitions \
             SET owner = 2, schedule_set = NULL, command_id = gen_random_uuid();",
        )
        .await
        .expect("make the schedule a data schedule");
    assert!(!schedule_input_finding_found(&harness, &stored, &accepting).await);
    assert!(schedule_input_finding_found(&harness, &stored, &rejecting).await);
    harness.teardown().await;
}

fn child_graph(task: &str) -> GraphBlueprint {
    let _ = task;
    child_graph_of_version(None)
}

/// One child node of `wf.child`: `version` `None` starts the newest
/// registered version (the build pins it into the stored shape).
fn child_graph_of_version(version: Option<i16>) -> GraphBlueprint {
    let mut child = GraphChildNodeSpec::new("wf.child");
    child.version = version;
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::child(1, "call", child, vec![])],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

#[tokio::test]
async fn a_builder_that_gives_another_shape_for_a_pending_child_is_builder_with_pending_child_changed(
) {
    let mut harness = GraphTestHarness::default_harness().await;
    harness.register_builder("wf.main", 1, |_| Ok(child_graph("same")));
    harness.register_builder("wf.child", 1, |_| Ok(one_task_graph()));
    harness.start_graph("wf.main", 1, b"{}").await;
    let _built = harness.pump_one_wake_up(None).await;
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let key = WorkflowCodeKey {
        name: name("wf.main"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("a version"),
    };
    let same_builder: Arc<dyn GraphBuilder> =
        Arc::new(|_ctx: &GraphBuildContext| Ok(child_graph("same")));
    let other_builder: Arc<dyn GraphBuilder> =
        Arc::new(|_ctx: &GraphBuildContext| Ok(one_task_graph()));
    // The build pinned version 1 (the newest registered) into the child node:
    // naming version 1 gives the same shape, naming version 2 another one.
    let same_version_builder: Arc<dyn GraphBuilder> =
        Arc::new(|_ctx: &GraphBuildContext| Ok(child_graph_of_version(Some(1))));
    let other_version_builder: Arc<dyn GraphBuilder> =
        Arc::new(|_ctx: &GraphBuildContext| Ok(child_graph_of_version(Some(2))));
    for (builder, expected) in [
        (same_builder, false),
        (other_builder, true),
        (same_version_builder, false),
        (other_version_builder, true),
    ] {
        let host = host_with(
            StoredValueOwner::TaskOutcome(name("unused")),
            vec![(key.clone(), builder)],
        );
        let inputs = LiveCheckInputs {
            declared: &request,
            config: &config,
            workload: WorkerWorkloadKind::WithWorkflows,
            codec: None,
            sample: DecodeSample::new(10).expect("a sample"),
            separate_databases: &[],
            host: &host,
            wake_up_time_limit: WakeUpTimeLimit::NoWorker,
        };
        let answer = check_live(&harness.pool, StatementLog::Off, &inputs)
            .await
            .expect("the live check runs");
        let found = matches!(
            answer,
            LiveCheckAnswer::Problems { findings: ref list, .. }
                if list
                    .iter()
                    .any(|f| matches!(f, LiveFinding::BuilderWithPendingChildChanged { .. }))
        );
        assert_eq!(found, expected);
    }
    harness.teardown().await;
}

#[tokio::test]
async fn a_separate_database_with_an_old_outbox_table_is_app_database_outbox_schema_old() {
    let harness = GraphTestHarness::default_harness().await;
    let app = TestDatabase::create_empty().await;
    let config = config_of(harness.db.url());
    let request = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let connection = separate_connection("orders", app.url(), polling());
    let client = perennial_core_store::test_support::connect(app.url()).await;
    client
        .batch_execute(
            "CREATE TABLE public.perennial_app_outbox (command_id uuid PRIMARY KEY, \
             queued_at timestamptz NOT NULL DEFAULT now(), kind smallint NOT NULL CHECK (kind BETWEEN 1 AND 5), \
             payload bytea NOT NULL)",
        )
        .await
        .expect("an old outbox table");
    let old = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    assert!(
        old.iter()
            .any(|f| matches!(f, LiveFinding::AppOutboxSchemaOld { .. })),
        "{old:?}"
    );
    client
        .batch_execute("DROP TABLE public.perennial_app_outbox")
        .await
        .expect("drop");
    ensure_app_outbox_schema(&connection.pool, &connection.outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let current = run(
        &harness,
        &request,
        &config,
        None,
        std::slice::from_ref(&connection),
    )
    .await;
    assert!(
        !current
            .iter()
            .any(|f| matches!(f, LiveFinding::AppOutboxSchemaOld { .. })),
        "{current:?}"
    );
    connection.pool.close();
    app.drop().await;
    harness.teardown().await;
}

#[test]
fn the_server_settings_that_bound_a_frozen_holder_and_an_unreadable_app_database_block_a_deploy() {
    use super::live_problems_of;
    use crate::check::CheckSeverity;
    let blocking = [
        LiveFinding::IdleTransactionTimeoutOff,
        LiveFinding::IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
            idle_timeout: Duration::from_secs(70),
            wake_up_time_limit: Duration::from_secs(60),
        },
        LiveFinding::AppDatabaseUnreadable {
            database: perennial_core_model::core::config::app_databases::AppDatabaseName::parse(
                "app",
            )
            .expect("a name"),
            cause: "refused".to_owned(),
        },
    ];
    for finding in &blocking {
        assert_eq!(
            live_problems_of(finding, &super::LiveSites::empty()).severity,
            CheckSeverity::Problem,
            "{finding:?}"
        );
    }
}

/// The stored step outcome of a run blocks a deploy while the run is open: the
/// next wake-up would quarantine it. After the end of the run it is advice.
#[tokio::test]
async fn a_stored_outcome_of_another_type_is_a_problem_until_its_run_ends() {
    let mut harness = durable_step_harness().await;
    open_run_with_an_ended_step(&mut harness).await;
    let config = config_of(harness.db.url());
    let request = durable_step_registration_request();
    let owner = StoredValueOwner::DurableStepOutcome {
        function: name("dur.step"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("version"),
        step: name("t.a"),
    };
    let host = host_with(owner, vec![]);
    let inputs = inputs_with(&request, &config, &host);

    let while_open = stored_outcome_severities(&harness.pool, &inputs).await;
    end_the_durable_run(&harness).await;
    let after_the_end = stored_outcome_severities(&harness.pool, &inputs).await;

    assert_eq!(while_open, [crate::check::CheckSeverity::Problem]);
    assert_eq!(after_the_end, [crate::check::CheckSeverity::Finding]);
    harness.teardown().await;
}

/// The severity of each stored outcome of another type that a live check of
/// `inputs` names.
async fn stored_outcome_severities(
    pool: &CorePool,
    inputs: &LiveCheckInputs<'_>,
) -> Vec<crate::check::CheckSeverity> {
    let findings = match check_live(pool, StatementLog::Off, inputs)
        .await
        .expect("the live check runs")
    {
        LiveCheckAnswer::Passed { .. } => Vec::new(),
        LiveCheckAnswer::Problems { findings, .. } => findings,
    };
    findings
        .iter()
        .filter(|finding| matches!(finding, LiveFinding::StoredOutcomeTypeChanged { .. }))
        .map(|finding| super::live_problems_of(finding, &super::LiveSites::empty()).severity)
        .collect()
}

#[test]
fn a_value_codec_that_cannot_decode_a_sample_is_a_problem_that_blocks() {
    use super::live_problems_of;
    use crate::check::CheckSeverity;
    let finding = LiveFinding::ValueCodecCannotDecode {
        task_run_id: uuid::Uuid::from_u128(1),
        cause: perennial_core_model::core::value_codec::ValueCodecError::MalformedHeader {
            header: None,
        },
    };
    assert_eq!(
        live_problems_of(&finding, &super::LiveSites::empty()).severity,
        CheckSeverity::Problem
    );
}

/// A workflow in the other form and a changed version are two causes with two
/// remedies, so each has its own code. A worker start gives the same codes.
#[test]
fn a_workflow_in_the_other_form_and_a_changed_version_have_two_codes() {
    let code_of = |conflict| {
        super::live_problems_of(
            &LiveFinding::RegistryConflict(conflict),
            &super::LiveSites::empty(),
        )
        .code
    };
    assert_eq!(
        code_of(RegistryConflict::WorkflowForm {
            workflow: "orders".to_owned(),
            stored: WorkflowForm::Graph,
            declared: WorkflowForm::DurableFunction,
        }),
        crate::check::CheckProblemCode::WorkflowFormConflict
    );
    assert_eq!(
        code_of(RegistryConflict::VersionDefinition {
            workflow: "orders".to_owned(),
            version: 1,
            field: "wake_up_priority",
            detail: "stored 50, declared 60".to_owned(),
        }),
        crate::check::CheckProblemCode::VersionDefinitionConflict
    );
}

#[test]
fn every_live_finding_has_a_problem_with_a_live_code() {
    use super::live_problems_of;
    use crate::check::CheckOrigin;
    let samples = [
        LiveFinding::SynchronousReplicationOff {
            cause: SynchronousReplicationGap::NoStandbyNames,
        },
        LiveFinding::IdleTransactionTimeoutOff,
        LiveFinding::ChildProcessExitNotSeen {
            worker_id: 1,
            child_pid: 2,
        },
        LiveFinding::AppDatabaseRelayWithoutListen {
            worker_id: 1,
            database: "orders".to_owned(),
            since: chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("a time"),
        },
        LiveFinding::TaskRunsWithoutLiveWorker {
            task: "t".to_owned(),
            task_runs: 2,
        },
        LiveFinding::RegistryConflict(RegistryConflict::EndHookTargetMaximum { rows: 5 }),
        LiveFinding::RegistryConflict(RegistryConflict::WorkflowForm {
            workflow: "w".to_owned(),
            stored: WorkflowForm::Graph,
            declared: WorkflowForm::DurableFunction,
        }),
        LiveFinding::GraphBuilderRemoved {
            workflow: "w".to_owned(),
            version: 1,
            unbuilt_runs: 2,
        },
        LiveFinding::ConnectionLimitUnreadable {
            server: "s".to_owned(),
            cause: "c".to_owned(),
        },
    ];
    for finding in &samples {
        assert_eq!(
            live_problems_of(finding, &super::LiveSites::empty())
                .code
                .origin(),
            CheckOrigin::Live
        );
    }
}

/// The live check answer names the installation id that the database
/// records, so `perennial check --live` can print the line that
/// `installation reset --current` needs.
#[tokio::test]
async fn the_live_check_answer_carries_the_recorded_installation_id() {
    use perennial_core_store::broker::installation::{read_installation_on, RecordedInstallation};

    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let declared = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let inputs = LiveCheckInputs {
        declared: &declared,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };
    let answer = check_live(&harness.pool, StatementLog::Off, &inputs)
        .await
        .expect("the live check runs");
    let stored = read_installation_on(&harness.pool)
        .await
        .expect("the installation id reads");
    let RecordedInstallation::Recorded(stored_id) = stored else {
        panic!("expected a recorded installation, met {stored:?}")
    };
    let installation = match answer {
        LiveCheckAnswer::Passed { installation, .. } => installation,
        LiveCheckAnswer::Problems { installation, .. } => installation,
    };
    assert_eq!(installation, RecordedInstallation::Recorded(stored_id));
    harness.teardown().await;
}

/// Tag 1 is a wait edge and tag 2 a hook; any other tag is a shape error
/// text, never a hook.
#[test]
fn a_task_reference_tag_other_than_wait_edge_or_hook_is_refused_and_never_a_hook() {
    assert_eq!(task_reference_of(1), Ok(TaskReference::WaitEdge));
    assert_eq!(task_reference_of(2), Ok(TaskReference::Hook));
    for tag in [0, 3, -1] {
        let refused = task_reference_of(tag).expect_err("a tag outside 1 and 2");
        assert!(refused.contains(&format!("reference {tag}")), "{refused}");
    }
}

/// The read of what the live workers registered uses one connection at a
/// time: a client whose pool has one connection gets its findings.
#[tokio::test]
async fn the_registration_findings_need_one_connection_of_the_pool() {
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness as Harness;
    use perennial_core_model::core::declarations::ClusterSettingsDeclaration;

    let h = Harness::default_harness().await;
    // A checkout of the pool of one waits 2 s at most.
    let one = perennial_core_store::broker::pools::core_pool_of_one_for_test_url(h.db.url(), 2);
    let cluster = ClusterSettingsDeclaration {
        stored_value_limit:
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                8_388_608,
            ),
        cluster_cap: None,
        worker_snapshot_days: 7,
        incident_record_days: 30,
        request_record_days: 1,
        batches_at_once: 4,
        lock_entries_for_other_apps:
            perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
    };

    let findings =
        super::workers::registration_findings(&one, StatementLog::Off, &[], &cluster).await;

    let report = format!("{findings:?}");
    one.close();
    h.teardown().await;
    assert!(findings.is_ok(), "{report}");
}

/// Every check of the live check holds one connection for all its reads: the
/// whole live check runs on a pool of one connection.
#[tokio::test]
async fn the_whole_live_check_needs_one_connection_of_the_pool() {
    let harness = GraphTestHarness::default_harness().await;
    // A checkout of the pool of one waits 2 s at most.
    let one =
        perennial_core_store::broker::pools::core_pool_of_one_for_test_url(harness.db.url(), 2);
    let config = config_of(harness.db.url());
    let declared = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    let inputs = LiveCheckInputs {
        declared: &declared,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };

    let answer = check_live(&one, StatementLog::Off, &inputs).await;

    let report = format!("{answer:?}");
    one.close();
    harness.teardown().await;
    assert!(answer.is_ok(), "{report}");
}

#[tokio::test]
async fn check_live_deduplicates_worker_facts_and_run_limits_and_batches_hook_targets() {
    let harness = GraphTestHarness::default_harness().await;
    let config = config_of(harness.db.url());
    let mut reg = declared(&ALL_TASKS, &ALL_WORKFLOWS);
    reg.run_limits.push(RunLimitDeclaration {
        name: "lim.count_check".to_owned(),
        initial_max_open: 4,
        when_full: RunLimitWhenFull::Wait,
        scope: RunLimitScope::WholeLimit,
        key_field: None,
        place_reuse: None,
    });
    if let Some(version) = reg.workflow_versions.first_mut() {
        version.run_hooks = vec![
            HookTargetSpec::Task {
                task_name: ALL_TASKS[0].to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            },
            HookTargetSpec::Task {
                task_name: ALL_TASKS[0].to_owned(),
                deadline: EndHookDeadline::AfterEnd(Duration::from_secs(30)),
            },
            HookTargetSpec::Task {
                task_name: ALL_TASKS[0].to_owned(),
                deadline: EndHookDeadline::AfterEnd(Duration::from_secs(60)),
            },
            HookTargetSpec::WorkflowVersion {
                workflow_name: ALL_WORKFLOWS[0].0.to_owned(),
                version: 1,
            },
            HookTargetSpec::WorkflowVersion {
                workflow_name: ALL_WORKFLOWS[0].0.to_owned(),
                version: 2,
            },
        ];
    }
    let inputs = LiveCheckInputs {
        declared: &reg,
        config: &config,
        workload: WorkerWorkloadKind::WithWorkflows,
        codec: None,
        sample: DecodeSample::new(10).expect("a sample"),
        separate_databases: &[],
        host: &empty_host(),
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    };

    let capture = perennial_core_store::test_support::LogCapture::new();
    let answer = {
        let _installed = capture.set_default();
        check_live(&harness.pool, StatementLog::Info, &inputs)
            .await
            .expect("check_live succeeds")
    };
    let _ = answer;

    let count = |stmt: &str| {
        capture
            .events()
            .into_iter()
            .filter(|rec| rec.field("statement") == Some(stmt))
            .count()
    };
    assert_eq!(count("ops_read_worker_facts"), 1);
    assert_eq!(count("check_live_run_limit_rows"), 1);
    assert_eq!(count("check_live_task_hook_targets_batch"), 1);
    assert_eq!(count("check_live_workflow_hook_targets_batch"), 1);

    harness.teardown().await;
}
