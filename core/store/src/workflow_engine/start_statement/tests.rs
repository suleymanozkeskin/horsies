//! Tests of the start statement: the pure parts (the run deadline, the
//! lineage columns) and the database parts that no broker test covers (the
//! trace of a start, the one transaction of a batch).
//!
//! The cases of the earlier file tested the start of the released workflow
//! model, which this start no longer has. Each one, with its reason:
//! - `a_task_chain_gives_one_workflow_row_and_one_row_per_node`,
//!   `the_start_command_holds_the_top_row_and_its_nodes_only`,
//!   `the_arguments_hold_one_aligned_element_per_row`: retired; a start
//!   writes the run row and its wake-up entry only, and the graph builds at
//!   its first wake-up (`broker::workflow_start` tests the rows).
//! - `an_empty_context_list_is_stored_as_null`,
//!   `the_args_from_text_is_in_key_order`: retired; a start has no node
//!   context and no argument map.
//! - `equal_starts_have_one_fingerprint_whatever_the_args_from_order_and_the_id`:
//!   retired here; the start digest is tested in `start_fingerprint`.
//! - `a_subworkflow_root_gets_a_prebuilt_child_after_its_parent`,
//!   `a_prebuilt_child_with_a_subworkflow_root_gets_its_own_child`,
//!   `a_dependent_subworkflow_node_is_not_built_at_the_start`,
//!   `a_subworkflow_root_whose_child_is_not_registered_gets_a_failed_record`,
//!   `a_subworkflow_root_whose_builder_fails_gets_a_failed_record`,
//!   `a_params_decode_failure_keeps_the_decode_text_without_a_class`: retired;
//!   a child run starts at its parent's wake-up, never at the root start.
//! - `a_task_node_without_a_resolved_queue_refuses_the_start`,
//!   `a_client_spec_takes_its_children_and_queue_classes_from_the_client`,
//!   `a_build_that_the_client_did_not_run_refuses_the_start`: retired; a
//!   start names a registered version, not a client-built spec.
//! - `a_traced_start_stores_its_carrier_on_every_row_of_the_tree`: rewritten
//!   as [`a_traced_start_stores_its_trace_id_and_carrier_on_the_run_row`].
//! - `the_start_writes_the_tree_in_one_statement`: rewritten as
//!   [`a_batch_with_a_refused_item_writes_no_run_of_the_batch`] (the one
//!   transaction of a batch).

use std::sync::Arc;
use std::time::Duration as StdDuration;

use super::resolve::{run_deadline_of, TimingDeadline};
use super::*;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use crate::history::commands::CoverageOptions;
use crate::test_support::TestDatabase;
use crate::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    WorkflowStartBatch, WorkflowStartItem, WorkflowStartTrace,
};
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};
use perennial_core_model::core::declarations::WorkflowRunDeadline;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, WorkflowDeclaration, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;

const GRAPH: &str = "start_statement.graph";

fn utc(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).expect("a time in range")
}

#[test]
fn a_start_deadline_wins_over_the_run_deadline_of_its_version() {
    let due = utc(1_000);
    let version = WorkflowRunDeadline::AfterDue(StdDuration::from_secs(60));
    assert_eq!(
        run_deadline_of(TimingDeadline::At(utc(1_010)), version, due),
        Some(utc(1_010))
    );
    assert_eq!(
        run_deadline_of(TimingDeadline::OfVersion, version, due),
        Some(utc(1_060))
    );
    assert_eq!(
        run_deadline_of(
            TimingDeadline::OfVersion,
            WorkflowRunDeadline::NoDeadline,
            due
        ),
        None
    );
}

#[test]
fn a_start_with_no_deadline_has_none_whatever_its_version_declares() {
    let due = utc(1_000);
    for version in [
        WorkflowRunDeadline::AfterDue(StdDuration::from_secs(60)),
        WorkflowRunDeadline::NoDeadline,
    ] {
        assert_eq!(
            run_deadline_of(TimingDeadline::NoDeadline, version, due),
            None
        );
    }
}

/// The registered version of `per_tenant.graph`: run limit 7 `per_tenant`,
/// keyed by the input field `tenant`.
fn version_keyed_by_tenant() -> super::resolve::VersionRow {
    super::resolve::VersionRow {
        workflow_name: "per_tenant.graph".to_owned(),
        meta: super::resolve::RegisteredVersionMeta {
            workflow_version_id: 11,
            version: 1,
            form: perennial_core_model::core::declarations::WorkflowForm::Graph,
            wake_up_priority: 50,
            run_limit: Some(crate::workflow_engine::limit_keying::RegisteredRunLimit {
                run_limit_id: 7,
                limit_name: "per_tenant".to_owned(),
                keying: crate::history::enqueue::RunLimitKeying::InputField {
                    key_field: "tenant".to_owned(),
                },
            }),
            route_id: Some(3),
            run_deadline: WorkflowRunDeadline::NoDeadline,
        },
    }
}

/// The resolve of one start of `per_tenant.graph` that declares its limit
/// keyed by the input field `field`.
fn resolve_start_keyed_by(
    field: &str,
) -> Result<Vec<super::resolve::ResolvedWorkflowItem>, StartWorkflowError> {
    let mut item = WorkflowStartItem::new("per_tenant.graph", Some(1), 1, br#"{}"#.to_vec());
    item.declared_run_limit = Some(
        crate::history::enqueue::DeclaredRunLimitBinding::input_field(
            "per_tenant",
            field,
            br#""acme""#,
        ),
    );
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("prepare the start");
    let timing = super::resolve::ResolvedTiming {
        started_at: utc(1_000),
        due_at: utc(1_000),
        is_delayed: false,
        deadline: TimingDeadline::OfVersion,
    };
    super::resolve::resolve_items(&[prepared], &[version_keyed_by_tenant()], vec![timing])
}

#[test]
fn a_start_that_declares_another_key_field_than_the_registered_one_is_refused() {
    assert!(matches!(
        resolve_start_keyed_by("org"),
        Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
            item_index: 0,
            version: 1,
            ..
        })
    ));
    let resolved = resolve_start_keyed_by("tenant").expect("the registered key field resolves");
    assert_eq!(resolved[0].run_limit_id, Some(7));
    assert_eq!(resolved[0].run_limit_name.as_deref(), Some("per_tenant"));
}

#[test]
fn each_lineage_writes_its_origin_and_only_its_own_columns() {
    let run = Uuid::from_u128(7);
    let root = Uuid::from_u128(9);
    let fire = ScheduleFireLineage {
        schedule_name_id: 3,
        fired_by: 2,
        fire_command_id: Some(Uuid::from_u128(11)),
        skipped_before: 4,
        fire_time: chrono::DateTime::UNIX_EPOCH,
    };
    let durable = StartLineage::StartedByDurableRun {
        started_by_workflow_run_id: run,
        started_by_step_seq: 5,
    };
    let rerun = StartLineage::RerunOf {
        rerun_of_workflow_run_id: run,
        rerun_root_workflow_run_id: root,
    };
    assert_eq!(StartLineage::Caller.columns(), (1, None, None));
    assert_eq!(StartLineage::ScheduleFire(fire).columns(), (2, None, None));
    assert_eq!(durable.columns(), (5, Some(run), Some(5)));
    assert_eq!(rerun.columns(), (4, None, None));
    assert_eq!(rerun.rerun_columns(), (Some(run), Some(root)));
    assert_eq!(durable.rerun_columns(), (None, None));
    assert_eq!(
        StartLineage::ScheduleFire(fire).fire_columns(),
        (Some(3), Some(2), Some(Uuid::from_u128(11)), Some(4))
    );
    assert_eq!(rerun.fire_columns(), (None, None, None, None));
}

/// One database with one graph workflow version on the queue `default`.
struct StartFixture {
    database: TestDatabase,
    pool: Arc<CorePool>,
    class_id: i16,
}

async fn start_fixture() -> StartFixture {
    let database = crate::test_support::installed_database().await;
    let mut client = crate::test_support::connect(database.url()).await;
    let class = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 30 },
    };
    let request = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 4243,
            hostname: "start-statement-host".to_owned(),
            process_name: "start-statement-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![class],
        error_codes: vec![],
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![WorkflowDeclaration {
            name: GRAPH.to_owned(),
            form: WorkflowForm::Graph,
            signals: vec![],
            published_value_names: vec![],
        }],
        workflow_versions: vec![WorkflowVersionDeclaration {
            workflow_name: GRAPH.to_owned(),
            body: WorkflowVersionBody::Graph,
            version: 1,
            wake_up_queue: "default".to_owned(),
            wake_up_priority: 50,
            execution_mode: ExecutionMode::SharedAsync,
            run_limit: None,
            run_deadline: WorkflowRunDeadline::NoDeadline,
            run_hooks: vec![],
            step_definitions: vec![],
            signals: vec![],
            retention: Some(RetentionKind::Period { days: 30 }),
        }],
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
    };
    let ids = register_worker(&mut client, &request)
        .await
        .expect("register the start fixture");
    let class_id = *ids.retention_classes.get(&class).expect("the class id");
    let pool = Arc::new(core_pool_for_test_url(database.url()));
    ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("cover the partitions");
    StartFixture {
        database,
        pool,
        class_id,
    }
}

#[tokio::test]
async fn a_traced_start_stores_its_trace_id_and_carrier_on_the_run_row() {
    let fx = start_fixture().await;
    let trace_id = Uuid::from_u128(0x0123_4567_89ab_cdef);
    let carrier = r#"{"traceparent":"00-0123456789abcdef-01"}"#.to_owned();
    let mut item = WorkflowStartItem::new(GRAPH, Some(1), fx.class_id, b"{}".to_vec());
    item.trace = Some(WorkflowStartTrace {
        trace_id,
        trace_carrier: carrier.clone(),
    });
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("prepare the start");
    let answer = start_workflow(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start the run");
    assert!(matches!(
        answer.item,
        StartWorkflowItemOutcome::Started { .. }
    ));
    let row = fx
        .database
        .client()
        .query_one(
            "SELECT trace_id, trace_carrier FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&prepared.workflow_run_id],
        )
        .await
        .expect("read the run row");
    assert_eq!(row.get::<_, Option<Uuid>>(0), Some(trace_id));
    assert_eq!(row.get::<_, Option<String>>(1), Some(carrier));
    fx.pool.close();
    fx.database.drop().await;
}

#[tokio::test]
async fn a_batch_with_a_refused_item_writes_no_run_of_the_batch() {
    let fx = start_fixture().await;
    let accepted = WorkflowStartItem::new(GRAPH, Some(1), fx.class_id, b"{}".to_vec());
    let mut refused = WorkflowStartItem::new(GRAPH, Some(1), fx.class_id, b"{}".to_vec());
    refused.deadline = WorkflowStartDeadline::At(utc(1_000));
    let batch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(vec![accepted, refused]),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("prepare the batch");
    let refusal = start_workflow_batch(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        StartMode::Fresh,
    )
    .await
    .expect_err("a deadline before the due time refuses the batch");
    assert!(
        matches!(refusal, StartWorkflowError::DeadlineNotAfterDueTime { .. }),
        "{refusal:?}"
    );
    let runs: i64 = fx
        .database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the runs")
        .get(0);
    assert_eq!(runs, 0, "no run of the batch was written");
    fx.pool.close();
    fx.database.drop().await;
}
