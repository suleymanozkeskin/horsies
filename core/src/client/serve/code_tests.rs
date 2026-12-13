//! `serve` against PostgreSQL: each refusal of a worker start that the
//! deployment or its environment causes answers `DeployError` with a code of
//! its own cause. Each test builds the cause on a real path (a manifest, the
//! definitions, or the stored registry) and reads the code of the refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::tests::{client_from, worker_document_on};
use crate::broker::registries::{
    CodeScheduleDeclaration, EndHookDeadline, ExecutionMode, HookTargetSpec,
    RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec, SegmentLimit,
    SegmentStepLimit, TaskDeclaration, TaskKind, TaskOptionsSpec, WorkflowDeclaration,
    WorkflowForm, WorkflowRunDeadline, WorkflowVersionDeclaration,
};
use crate::catalog::DeployCode;
use crate::client::client_core::tests::{empty_definitions, small_config};
use crate::core::config::PostgresConfig;
use crate::refusal::{Refusal, RefusalCode, RefusalKind};
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{idle_child_recording_pid, TestDir};
use crate::worker::from_manifest::AppDefinitions;
use crate::worker_manifest::tests::parsed;

/// The most time a refused start takes: it ends before any child starts.
const REFUSED_START_BOUND: Duration = Duration::from_secs(60);

/// The refusal that `serve` answers on `config` for a worker whose manifest
/// document is `edit` applied to the document of one isolated child.
async fn serve_refused_on(
    config: PostgresConfig,
    definitions: AppDefinitions,
    edit: impl FnOnce(&mut Value),
) -> Refusal {
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let url = config.database_url.clone();
    let mut document = worker_document_on(&url, &command);
    edit(&mut document);
    let client = client_from(config, parsed(&document), definitions);
    let ended = tokio::time::timeout(REFUSED_START_BOUND, client.serve(CancellationToken::new()))
        .await
        .expect("a refused start ends within its bound");
    ended.expect_err("the start is refused")
}

/// The refusal that `serve` answers on `database` for `definitions`.
async fn serve_refused(database: &TestDatabase, definitions: AppDefinitions) -> Refusal {
    serve_refused_on(small_config(database.url()), definitions, |_| {}).await
}

fn assert_deploy(refused: &Refusal, code: DeployCode) {
    assert_eq!(refused.kind, RefusalKind::Deploy(code), "{refused:?}");
    assert_eq!(refused.code(), RefusalCode::from(code));
}

/// The refusal of a worker whose manifest lists `queues` as its custom
/// queues.
async fn serve_refused_for_queues(queues: &Value) -> Refusal {
    let database = TestDatabase::create().await;
    let refused = serve_refused_on(
        small_config(database.url()),
        empty_definitions(),
        |document| {
            document["claim"]["queues"] = json!({"kind": "CUSTOM", "queues": queues});
        },
    )
    .await;
    database.drop().await;
    refused
}

fn queue(name: &str, max_concurrency: &Value) -> Value {
    json!({"name": name, "priority": 50, "max_concurrency": max_concurrency})
}

#[tokio::test]
async fn a_worker_with_an_empty_list_of_custom_queues_is_refused_with_workers_serves_no_queue() {
    let refused = serve_refused_for_queues(&json!([])).await;
    assert_deploy(&refused, DeployCode::WorkerServesNoQueue);
}

#[tokio::test]
async fn a_custom_queue_with_an_empty_name_is_refused_with_its_own_code() {
    let refused = serve_refused_for_queues(&json!([queue("", &json!({"kind": "NO_LIMIT"}))])).await;
    assert_deploy(&refused, DeployCode::ServedQueueNameEmpty);
}

#[tokio::test]
async fn a_custom_queue_with_a_name_above_the_registry_bound_is_refused_with_its_own_code() {
    let long = "q".repeat(crate::broker::registries::QUEUE_NAME_MAX_BYTES + 1);
    let refused =
        serve_refused_for_queues(&json!([queue(&long, &json!({"kind": "NO_LIMIT"}))])).await;
    assert_deploy(&refused, DeployCode::ServedQueueNameTooLong);
}

#[tokio::test]
async fn a_custom_queue_with_a_cap_of_zero_is_refused_with_its_own_code() {
    let refused = serve_refused_for_queues(&json!([queue(
        "capped",
        &json!({"kind": "TASKS", "tasks": 0})
    )]))
    .await;
    assert_deploy(&refused, DeployCode::ServedQueueCapOfZero);
}

/// A session URL on another database never receives the `NOTIFY` of the main
/// URL: it keeps no session state for the worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_url_that_keeps_no_session_state_is_refused_with_its_own_code() {
    let main = TestDatabase::create().await;
    let session = TestDatabase::create_empty().await;
    let mut config =
        PostgresConfig::from_pgbouncer_urls(main.url().to_owned(), session.url().to_owned());
    config.pool_size = 4;
    config.max_overflow = 0;
    config.pool_timeout_seconds = 5;

    let session_url = session.url().to_owned();
    let refused = serve_refused_on(config, empty_definitions(), |document| {
        document["database"]["pgbouncer_transaction_mode"] = json!(true);
        document["database"]["session_database"] = json!({"kind": "SEPARATE", "url": session_url});
    })
    .await;

    assert_deploy(&refused, DeployCode::SessionUrlKeepsNoSessionState);
    main.drop().await;
    session.drop().await;
}

/// `OWN_CORE` placement is planned on Linux only.
#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn a_profile_that_asks_for_own_core_placement_off_linux_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let refused = serve_refused_on(
        small_config(database.url()),
        empty_definitions(),
        |document| {
            document["profiles"]["only"]["parent_cpu"] = json!("OWN_CORE");
        },
    )
    .await;
    assert_deploy(&refused, DeployCode::WorkerPlacementNotOnLinux);
    database.drop().await;
}

fn options() -> TaskOptionsSpec {
    TaskOptionsSpec::from_encoded(b"{}".to_vec())
}

fn task(name: &str, kind: TaskKind) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        kind,
        queue_name: match kind {
            TaskKind::Queued => Some("default".to_owned()),
            TaskKind::DatabaseStep => None,
        },
        execution_mode: match kind {
            TaskKind::Queued => Some(ExecutionMode::Isolated),
            TaskKind::DatabaseStep => None,
        },
        options: options(),
        run_limit: None,
        published_value_names: Vec::new(),
    }
}

fn with_tasks(tasks: Vec<TaskDeclaration>) -> AppDefinitions {
    AppDefinitions {
        tasks,
        ..empty_definitions()
    }
}

fn workflow(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    }
}

fn version(name: &str, segment_limit: SegmentLimit) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        segment_limit,
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
        signals: Vec::new(),
    }
}

fn with_workflow(
    form: WorkflowForm,
    edit: impl FnOnce(&mut WorkflowVersionDeclaration),
    segment_limit: SegmentLimit,
) -> AppDefinitions {
    let mut declared = version("flow", segment_limit);
    edit(&mut declared);
    AppDefinitions {
        workflows: vec![workflow("flow", form)],
        workflow_versions: vec![declared],
        ..empty_definitions()
    }
}

fn steps() -> SegmentLimit {
    SegmentLimit::Steps(SegmentStepLimit::new(10).expect("a segment limit"))
}

#[tokio::test]
async fn a_queued_task_with_no_queue_name_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let mut declared = task("t", TaskKind::Queued);
    declared.queue_name = None;
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(&refused, DeployCode::QueuedTaskWithoutQueueName);
    database.drop().await;
}

#[tokio::test]
async fn a_queued_task_with_no_execution_mode_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let mut declared = task("t", TaskKind::Queued);
    declared.execution_mode = None;
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(&refused, DeployCode::QueuedTaskWithoutExecutionMode);
    database.drop().await;
}

#[tokio::test]
async fn a_database_step_task_with_a_queue_name_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let mut declared = task("step", TaskKind::DatabaseStep);
    declared.queue_name = Some("default".to_owned());
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(
        &refused,
        DeployCode::DatabaseStepTaskWithQueueOrExecutionMode,
    );
    database.drop().await;
}

#[tokio::test]
async fn a_database_step_task_with_a_run_limit_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let mut declared = task("step", TaskKind::DatabaseStep);
    declared.run_limit = Some(RunLimitBinding {
        limit_name: "l".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(&refused, DeployCode::DatabaseStepTaskWithRunLimit);
    database.drop().await;
}

#[tokio::test]
async fn a_task_on_a_queue_that_no_worker_registered_is_refused_with_queue_not_registered() {
    let database = TestDatabase::create().await;
    let mut declared = task("t", TaskKind::Queued);
    declared.queue_name = Some("elsewhere".to_owned());
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(&refused, DeployCode::QueueNotRegistered);
    database.drop().await;
}

#[tokio::test]
async fn a_graph_version_with_a_segment_limit_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let definitions = with_workflow(WorkflowForm::Graph, |_| {}, steps());
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::SegmentLimitOnGraphVersion);
    database.drop().await;
}

#[tokio::test]
async fn a_durable_function_version_without_a_segment_limit_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let definitions = with_workflow(
        WorkflowForm::DurableFunction,
        |_| {},
        SegmentLimit::NoSegments,
    );
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::SegmentLimitMissing);
    database.drop().await;
}

#[tokio::test]
async fn a_graph_version_that_declares_observed_runs_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let definitions = with_workflow(
        WorkflowForm::Graph,
        |declared| {
            declared.observed_definitions =
                vec![crate::broker::registries::WaitTarget::Task("t".to_owned())];
        },
        SegmentLimit::NoSegments,
    );
    let mut definitions = definitions;
    definitions.tasks = vec![task("t", TaskKind::Queued)];
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::GraphVersionDeclaresObservedOrSentRuns);
    database.drop().await;
}

#[tokio::test]
async fn a_run_hook_on_a_database_step_task_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let mut definitions = with_workflow(
        WorkflowForm::Graph,
        |declared| {
            declared.run_hooks = vec![HookTargetSpec::Task {
                task_name: "step".to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            }];
        },
        SegmentLimit::NoSegments,
    );
    definitions.tasks = vec![task("step", TaskKind::DatabaseStep)];
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::EndHookTargetNotQueuedTask);
    database.drop().await;
}

fn schedule(
    name: &str,
    target: ScheduleTargetSpec,
    family: RetentionFamily,
) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target,
        retention_class: RetentionClassDeclaration {
            family,
            kind: RetentionKind::Forever,
        },
        pattern: "0 * * * *".to_owned(),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: Vec::new(),
        request_digest: Uuid::nil(),
        next_fire_at: chrono::Utc::now(),
        config_hash: [0; 32],
    }
}

fn task_target(name: &str, priority: Option<i16>) -> ScheduleTargetSpec {
    ScheduleTargetSpec::Task {
        task_name: name.to_owned(),
        priority,
        deadline_after: None,
    }
}

fn with_schedule(declared: CodeScheduleDeclaration, tasks: Vec<TaskDeclaration>) -> AppDefinitions {
    AppDefinitions {
        tasks,
        code_schedules: vec![declared],
        ..empty_definitions()
    }
}

#[tokio::test]
async fn a_schedule_of_a_task_with_a_workflow_retention_class_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let declared = schedule("s", task_target("t", None), RetentionFamily::Workflow);
    let refused = serve_refused(
        &database,
        with_schedule(declared, vec![task("t", TaskKind::Queued)]),
    )
    .await;
    assert_deploy(&refused, DeployCode::TaskScheduleRetentionClassNotOfTasks);
    database.drop().await;
}

#[tokio::test]
async fn a_schedule_of_a_workflow_with_a_task_retention_class_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let target = ScheduleTargetSpec::Workflow {
        workflow_name: "flow".to_owned(),
    };
    let declared = schedule("s", target, RetentionFamily::Task);
    let refused = serve_refused(&database, with_schedule(declared, Vec::new())).await;
    assert_deploy(
        &refused,
        DeployCode::WorkflowScheduleRetentionClassNotOfWorkflows,
    );
    database.drop().await;
}

#[tokio::test]
async fn a_schedule_with_a_priority_outside_the_range_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let declared = schedule("s", task_target("t", Some(30_000)), RetentionFamily::Task);
    let refused = serve_refused(
        &database,
        with_schedule(declared, vec![task("t", TaskKind::Queued)]),
    )
    .await;
    assert_deploy(&refused, DeployCode::SchedulePriorityOutOfRange);
    database.drop().await;
}

#[tokio::test]
async fn a_schedule_on_a_database_step_task_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let declared = schedule("s", task_target("step", None), RetentionFamily::Task);
    let refused = serve_refused(
        &database,
        with_schedule(declared, vec![task("step", TaskKind::DatabaseStep)]),
    )
    .await;
    assert_deploy(&refused, DeployCode::ScheduleTargetNotQueuedTask);
    database.drop().await;
}

fn run_limit(scope: RunLimitScope, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: "l".to_owned(),
        initial_max_open: 5,
        place_reuse_after: None,
        when_full,
        key_field: None,
        scope,
    }
}

/// A stored run limit `l` that differs from the declared one in what it
/// does when it is full.
async fn store_run_limit_that_waits(database: &TestDatabase) {
    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_run_limits \
                 (run_limit_id, max_open, place_reuse_after, when_full, name, key_field, scope) \
             VALUES (1, 5, NULL, 1, 'l', NULL, 1)",
            &[],
        )
        .await
        .expect("store a run limit");
}

#[tokio::test]
async fn a_run_limit_registered_with_another_definition_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    store_run_limit_that_waits(&database).await;
    let definitions = AppDefinitions {
        run_limits: vec![run_limit(
            RunLimitScope::WholeLimit,
            RunLimitWhenFull::Refuse,
        )],
        ..empty_definitions()
    };
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::RunLimitDefinitionConflict);
    database.drop().await;
}

/// A workflow that the database stores as a graph and the definitions
/// declare as a durable function.
#[tokio::test]
async fn a_workflow_registered_in_the_other_form_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_workflows (workflow_id, form, name) VALUES (1, 1, 'flow')",
            &[],
        )
        .await
        .expect("store a graph workflow");
    let definitions = with_workflow(WorkflowForm::DurableFunction, |_| {}, steps());
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::WorkflowFormConflict);
    database.drop().await;
}

#[tokio::test]
async fn a_workflow_declared_twice_is_refused_with_its_own_code() {
    let database = TestDatabase::create().await;
    let definitions = AppDefinitions {
        workflows: vec![
            workflow("flow", WorkflowForm::Graph),
            workflow("flow", WorkflowForm::Graph),
        ],
        ..empty_definitions()
    };
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::WorkflowListedTwice);
    database.drop().await;
}
