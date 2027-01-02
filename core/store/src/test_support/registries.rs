//! Helpers of the tests of `broker::registries`.

use crate::broker::core_rows::column;
use crate::broker::registries::{
    RegistrationRequest, WorkerIdentity, WorkerRegistration, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_db::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::declarations::{
    test_durable_body, ClusterCapDeclaration, ClusterSettingsDeclaration, QueueDeclaration,
    RetentionClassDeclaration, RetentionFamily, RetentionKind, TaskDeclaration, TaskOptionsSpec,
    TaskPlacement, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
    WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::ExecutionMode;
use tokio_postgres::Client;

static READ_REGISTRATION: TypedStatement = TypedStatement::new(
    "test_support_read_registration",
    "SELECT booted_at FROM perennial.perennial_workers WHERE worker_id = $1",
    &[ParameterType::Int4],
);

/// As [`registration_of`], over the connection `client`.
pub async fn registration_on(client: &Client, worker_id: i32) -> WorkerRegistration {
    let row = client
        .query_one(READ_REGISTRATION.sql(), &[&worker_id])
        .await
        .expect("the worker has a row");
    WorkerRegistration {
        worker_id,
        booted_at: row.get(0),
    }
}

/// The registration that the row of worker `worker_id` shows now.
///
/// Panics: the row is not there or cannot be read.
pub async fn registration_of(pool: &CorePool, worker_id: i32) -> WorkerRegistration {
    let bound = READ_REGISTRATION.bind().value(&worker_id).finish();
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await
        .expect("read the row of the worker");
    let row = rows.first().expect("the worker has a row");
    WorkerRegistration {
        worker_id,
        booted_at: column(row, &READ_REGISTRATION, "booted_at").expect("a start time"),
    }
}

pub(crate) fn default_worker(name: &str) -> WorkerIdentity {
    WorkerIdentity {
        pid: 4242,
        hostname: "worker-host-1".to_owned(),
        process_name: name.to_owned(),
        capabilities: vec![1, 2, 3],
        death_span: TEST_DEATH_SPAN,
        settle_span: TEST_SETTLE_SPAN,
        claim_lease: TEST_CLAIM_LEASE,
        configuration: crate::broker::registries::StartedConfiguration::NoProfile,
    }
}

pub(crate) fn cap_of(limit: i32, stripes: Option<i16>) -> ClusterCapDeclaration {
    ClusterCapDeclaration { limit, stripes }
}

pub(crate) fn default_cluster_settings() -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit:
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                1_048_576,
            ),
        cluster_cap: None,
        worker_snapshot_days: 30,
        incident_record_days: 30,
        request_record_days: 30,
        batches_at_once: 4,
        lock_entries_for_other_apps:
            perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
    }
}

pub fn empty_request(worker_name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: default_worker(worker_name),
        prefetch_buffer: 0,
        retention_classes: vec![
            RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: RetentionKind::Period { days: 14 },
            },
            RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: RetentionKind::Period { days: 14 },
            },
        ],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: default_cluster_settings(),
    }
}

pub fn uncapped_queue(name: &str, priority: i16) -> QueueDeclaration {
    QueueDeclaration {
        name: name.to_owned(),
        priority,
        permit_limit: None,
        stripe_count: None,
    }
}

pub fn queued_task(name: &str, queue: &str, mode: ExecutionMode) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue.to_owned(),
            execution_mode: mode,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        options: TaskOptionsSpec::from_encoded(b"default-task-options".to_vec()),
        published_value_names: vec![],
    }
}

pub fn simple_workflow(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: vec![],
        published_value_names: vec![],
    }
}

/// The graph workflows that `simple_version` declares versions of.
pub(crate) const GRAPH_WORKFLOWS_WITH_VERSIONS: [&str; 2] = ["wf.long_hook", "wf.timed"];

pub fn simple_version(
    workflow_name: &str,
    version: i16,
    wake_up_queue: &str,
    mode: ExecutionMode,
) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: workflow_name.to_owned(),
        body: match GRAPH_WORKFLOWS_WITH_VERSIONS.contains(&workflow_name) {
            true => WorkflowVersionBody::Graph,
            false => test_durable_body(),
        },
        version,
        wake_up_queue: wake_up_queue.to_owned(),
        wake_up_priority: 50,
        execution_mode: mode,
        run_limit: None,
        run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
        run_hooks: vec![],
        step_definitions: vec![],
        signals: vec![],
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}
