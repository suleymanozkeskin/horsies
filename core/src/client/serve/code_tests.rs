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

use super::tests::{client_from, worker_document_on};
use crate::client::client_core::tests::{empty_definitions, small_config};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::config::PostgresConfig;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    QueueDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, SegmentStepLimit, TaskDeclaration,
    TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_model::refusal::{Refusal, RefusalCode, RefusalKind};
use perennial_core_store::broker::registries::register_worker;
use perennial_core_store::test_support::registries::empty_request;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::executor::slots::scripted::idle_child_recording_pid;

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

/// A session URL on another database never receives the `NOTIFY` of the main
/// URL: it keeps no session state for the worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_url_that_keeps_no_session_state_is_refused_with_its_own_code() {
    let main = perennial_core_store::test_support::installed_database().await;
    let session = TestDatabase::create_empty().await;
    let mut config =
        PostgresConfig::from_pgbouncer_urls(main.url().to_owned(), session.url().to_owned());
    config.pool_size = 4;
    config.max_overflow = 0;
    config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(5);

    let session_url = session.url().to_owned();
    let refused = serve_refused_on(config, empty_definitions(), |document| {
        document["database"]["session_database"] = json!({"kind": "SEPARATE", "url": session_url});
    })
    .await;

    assert_deploy(&refused, DeployCode::SessionUrlKeepsNoSessionState);
    main.drop().await;
    session.drop().await;
}

/// A separate app database whose installation id is the Perennial database's
/// is refused at the worker boot with `APP_DATABASE_IS_ENGINE_DATABASE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_app_database_that_is_the_perennial_database_is_refused_at_boot_with_its_own_code() {
    let main = perennial_core_store::test_support::installed_database().await;
    let app_url = main.url().to_owned();
    let refused = serve_refused_on(small_config(main.url()), empty_definitions(), |document| {
        document["app_databases"] = json!({
            "orders": {
                "kind": "SEPARATE",
                "database_url": app_url,
                "schema": "public",
                "relay_wake": {"kind": "POLL", "every_micros": 10_000_000_u64}
            }
        });
    })
    .await;
    assert_deploy(&refused, DeployCode::AppDatabaseIsEngineDatabase);
    main.drop().await;
}

/// `OWN_CORE` placement is planned on Linux only.
#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn a_profile_that_asks_for_own_core_placement_off_linux_is_refused_with_its_own_code() {
    let database = perennial_core_store::test_support::installed_database().await;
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

fn queued_task(name: &str, queue_name: &str) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue_name.to_owned(),
            execution_mode: ExecutionMode::Isolated,
            run_limit: None,
            retention: Some(
                perennial_core_model::core::declarations::RetentionKind::Period { days: 14 },
            ),
        },
        options: options(),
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

fn version(name: &str, body: WorkflowVersionBody) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        body,
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        signals: Vec::new(),
        retention: Some(
            perennial_core_model::core::declarations::RetentionKind::Period { days: 14 },
        ),
    }
}

fn durable_body() -> WorkflowVersionBody {
    WorkflowVersionBody::DurableFunction {
        segment_limit: SegmentStepLimit::new(10).expect("a segment limit"),
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    }
}

#[tokio::test]
async fn a_task_on_a_queue_that_no_worker_registered_is_refused_with_queue_not_registered() {
    let database = perennial_core_store::test_support::installed_database().await;
    let declared = queued_task("t", "elsewhere");
    let refused = serve_refused(&database, with_tasks(vec![declared])).await;
    assert_deploy(&refused, DeployCode::QueueNotRegistered);
    database.drop().await;
}

fn run_limit(scope: RunLimitScope, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: "l".to_owned(),
        initial_max_open: 5,
        place_reuse: None,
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
            "INSERT INTO perennial.perennial_run_limits \
                 (run_limit_id, max_open, initial_max_open, place_reuse_after, when_full, name, \
                  key_field, scope) \
             VALUES (1, 5, 5, NULL, 1, 'l', NULL, 1)",
            &[],
        )
        .await
        .expect("store a run limit");
}

#[tokio::test]
async fn a_run_limit_registered_with_another_definition_is_refused_with_its_own_code() {
    let database = perennial_core_store::test_support::installed_database().await;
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

/// A live worker of another build serves `first` with the limit `l`, whose runs
/// wait for runs of `second`. The runs of `second` in this build wait for `first`.
/// Each build has no cycle of its own.
#[tokio::test]
async fn a_run_limit_cycle_with_the_versions_of_another_build_is_refused_with_its_own_code() {
    let database = perennial_core_store::test_support::installed_database().await;
    let waits_for = |name: &str, target: &str| WorkflowVersionDeclaration {
        step_definitions: vec![WaitTarget::Workflow(target.to_owned())],
        ..version(name, durable_body())
    };
    let flows = || {
        ["first", "second"]
            .map(|name| workflow(name, WorkflowForm::DurableFunction))
            .to_vec()
    };
    let mut other_build = empty_request("another-build");
    other_build.queues = vec![QueueDeclaration {
        name: "default".to_owned(),
        priority: 50,
        permit_limit: None,
        stripe_count: None,
    }];
    other_build.run_limits = vec![run_limit(RunLimitScope::WholeLimit, RunLimitWhenFull::Wait)];
    other_build.workflows = flows();
    other_build.workflow_versions = vec![WorkflowVersionDeclaration {
        run_limit: Some(RunLimitBinding {
            limit_name: "l".to_owned(),
            scope: RunLimitScope::WholeLimit,
        }),
        ..waits_for("first", "second")
    }];
    let mut client = database.connect().await;
    let _serving = register_worker(&mut client, &other_build)
        .await
        .expect("the other build has no cycle");

    let definitions = AppDefinitions {
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        }],
        workflows: flows(),
        workflow_versions: vec![waits_for("second", "first")],
        ..empty_definitions()
    };
    let refused = serve_refused(&database, definitions).await;

    assert_deploy(&refused, DeployCode::RunLimitWaitCycleWithAnotherBuild);
    assert!(refused.detail.as_str().contains("l -> l"), "{refused:?}");
    database.drop().await;
}

/// A workflow that the database stores as a graph and the definitions
/// declare as a durable function.
#[tokio::test]
async fn a_workflow_registered_in_the_other_form_is_refused_with_its_own_code() {
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workflows (workflow_id, form, name) VALUES (1, 1, 'flow')",
            &[],
        )
        .await
        .expect("store a graph workflow");
    let definitions = AppDefinitions {
        workflows: vec![workflow("flow", WorkflowForm::DurableFunction)],
        workflow_versions: vec![version("flow", durable_body())],
        ..empty_definitions()
    };
    let refused = serve_refused(&database, definitions).await;
    assert_deploy(&refused, DeployCode::WorkflowFormConflict);
    database.drop().await;
}
