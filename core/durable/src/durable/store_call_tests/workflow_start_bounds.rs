//! Tests of the bounds of a workflow start and of a registration: the start key, the start input, a keyed start after its run leaf is dropped, a repeated name and version, and a run limit.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use chrono::Utc;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkflowDeclaration,
    WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::KEY_TEXT_PLAIN_MAXIMUM;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{NoticeDrain, ReplayedRunEnd};
use perennial_core_store::broker::registries::{
    register_worker, RegistrationError, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::history::ddl::runtime_names::period_leaf_name;
use perennial_core_store::history::identity::uuid7::MonotonicUuid7Generator;
use perennial_core_store::history::periods::aligned_range_for_date;
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    WorkflowStartValidationError,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};
use uuid::Uuid;

/// A start item of `workflow` whose key is `key` kept for one hour.
fn keyed_item(h: &GraphTestHarness, workflow: &str, key: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, 3600).expect("a key of 1 to 255 bytes"));
    item
}

async fn start_item(
    h: &GraphTestHarness,
    item: &WorkflowStartItem,
    mode: StartMode,
) -> StartWorkflowItemOutcome {
    let prepared =
        prepare_workflow_start(item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        mode,
    )
    .await
    .expect("start the workflow")
    .item
}

fn started_id(outcome: &StartWorkflowItemOutcome) -> Uuid {
    match outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => *workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected Started, got {other:?}")
        }
    }
}

#[tokio::test]
async fn one_key_text_on_two_definitions_starts_two_runs() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    let first = start_item(
        &h,
        &keyed_item(&h, "wf.main", "shared-key"),
        StartMode::Fresh,
    )
    .await;
    let second = start_item(
        &h,
        &keyed_item(&h, "wf.child", "shared-key"),
        StartMode::Fresh,
    )
    .await;
    let (first_id, second_id) = (started_id(&first), started_id(&second));
    assert_ne!(first_id, second_id, "a key is unique per definition");
    let again = start_item(
        &h,
        &keyed_item(&h, "wf.main", "shared-key"),
        StartMode::Fresh,
    )
    .await;
    match again {
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id, ..
        } => assert_eq!(
            workflow_run_id, first_id,
            "the same key on the same definition replays its run"
        ),
        other @ StartWorkflowItemOutcome::Started { .. } => {
            panic!("expected a replay, got {other:?}")
        }
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_start_key_of_zero_or_256_bytes_is_refused_by_the_start_path() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    let config = PrepareWorkflowStartConfig::default();
    let at_the_bound = "k".repeat(KEY_TEXT_PLAIN_MAXIMUM);
    let accepted = keyed_item(&h, "wf.main", &at_the_bound);
    assert!(
        prepare_workflow_start(&accepted, &config).is_ok(),
        "255 bytes pass"
    );
    for bytes in [0_usize, KEY_TEXT_PLAIN_MAXIMUM + 1] {
        let mut item =
            WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
        item.once = Some(SendOnce {
            key: "k".repeat(bytes),
            keep_micros: Some(3_600_000_000),
        });
        assert!(
            matches!(
                prepare_workflow_start(&item, &config),
                Err(WorkflowStartValidationError::InvalidKey { actual_bytes }) if actual_bytes == bytes
            ),
            "a key of {bytes} bytes is refused with its length"
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_start_after_its_run_leaf_is_dropped_replays_the_ended_run() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    let old_day = Utc::now() - chrono::TimeDelta::days(90);
    let covered = covered_workflow_range(&h.pool, h.workflow_class_id, old_day).await;
    let mut generator = MonotonicUuid7Generator::new(move || old_day.timestamp_millis(), || 21);
    let mut item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(generator.mint().expect("an id of the old day"));
    item.once = Some(SendOnce::forever("survives-the-drop").expect("a key"));
    let first_id = started_id(&start_item(&h, &item, StartMode::Repeat).await);

    let client = h.db.client();
    let _ended = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&first_id, &h.workflow_class_id],
        )
        .await
        .expect("end the run");
    let (lower_date, _) = aligned_range_for_date(old_day.date_naive(), covered.leaf_days);
    let leaf = period_leaf_name("perennial_workflow_runs", h.workflow_class_id, lower_date)
        .expect("the run leaf name");
    client
        .batch_execute(&format!("DROP TABLE perennial.{};", leaf.as_str()))
        .await
        .expect("drop the run leaf");

    item.workflow_run_id = None;
    match start_item(&h, &item, StartMode::Fresh).await {
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id,
            end_kind,
            kept_until,
        } => {
            assert_eq!(workflow_run_id, first_id, "the key answers the ended run");
            assert_eq!(
                end_kind,
                ReplayedRunEnd::Ended(RunEndKind::Completed),
                "the end kind is read from the key row"
            );
            assert_eq!(kept_until, None, "a forever key has no end of keeping");
        }
        other @ StartWorkflowItemOutcome::Started { .. } => {
            panic!("a key kept forever replays after the leaf drop, got {other:?}")
        }
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_start_input_over_the_registered_limit_is_refused() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.db.client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower the registered limit");
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, vec![b'x'; 2048]);
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default());
    let refused = match prepared {
        Err(prepare) => Err(StartWorkflowError::Validation(prepare)),
        Ok(prepared) => {
            start_workflow(
                &h.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                StartMode::Fresh,
            )
            .await
        }
    };
    assert!(
        matches!(
            refused,
            Err(StartWorkflowError::ValueOverRegisteredLimit {
                limit_bytes: 1024,
                ..
            })
        ),
        "the start refuses an input over the registered limit: {refused:?}"
    );
    h.teardown().await;
}

/// One workflow `wf.one` with one version, and `limits` as the run limits.
fn minimal_request(
    versions: Vec<WorkflowVersionDeclaration>,
    limits: Vec<RunLimitDeclaration>,
) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 4242,
            hostname: "bounds-host".to_owned(),
            process_name: "bounds-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        }],
        error_codes: Vec::new(),
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: limits,
        tasks: Vec::new(),
        workflows: vec![WorkflowDeclaration {
            name: "wf.one".to_owned(),
            form: WorkflowForm::Graph,
            signals: Vec::new(),
            published_value_names: Vec::new(),
        }],
        workflow_versions: versions,
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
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
        },
    }
}

fn version_one() -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: "wf.one".to_owned(),
        body: WorkflowVersionBody::Graph,
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::SharedAsync,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        signals: Vec::new(),
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}

#[tokio::test]
async fn a_registration_that_repeats_a_name_and_version_is_refused() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = perennial_core_store::test_support::connect(db.url()).await;
    let request = minimal_request(vec![version_one(), version_one()], Vec::new());
    let refused = register_worker(&mut client, &request).await;
    assert!(
        matches!(
            &refused,
            Err(RegistrationError::InvalidDeclaration(text))
                if text.contains("duplicate workflow version declaration") && text.contains("wf.one")
        ),
        "a repeated (name, version) is refused: {refused:?}"
    );
    let once = minimal_request(vec![version_one()], Vec::new());
    register_worker(&mut client, &once)
        .await
        .expect("one version registers");
    db.drop().await;
}

#[tokio::test]
async fn a_run_limit_of_less_than_one_place_is_refused() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = perennial_core_store::test_support::connect(db.url()).await;
    for places in [0_i32, -1] {
        let limit = RunLimitDeclaration {
            name: "wf.limit".to_owned(),
            initial_max_open: places,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        };
        let request = minimal_request(vec![version_one()], vec![limit]);
        let refused = register_worker(&mut client, &request).await;
        assert!(
            matches!(
                &refused,
                Err(RegistrationError::InvalidDeclaration(text))
                    if text.contains("initial_max_open") && text.contains(&places.to_string())
            ),
            "a run limit of {places} places is refused: {refused:?}"
        );
    }
    db.drop().await;
}
