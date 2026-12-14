//! `serve` against PostgreSQL: a client with no worker is refused; a closed
//! client is a defect; a worker on an empty database installs the schema,
//! takes the notice handlers and stops on its token.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};

use super::*;
use crate::broker::migrations::BASELINE_MIGRATION_VERSION;
use crate::catalog::InvalidCallCode;
use crate::check::CheckedClient;
use crate::client::client_core::tests::{app_code, checked_on, empty_definitions, small_config};
use crate::client::{ClientConfig, ClientConfigData, ConnectInputs, SendsAndStarts, WorkerChoice};
use crate::events::FeedNotice;
use crate::refusal::RefusalCode;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{idle_child_recording_pid, TestDir};
use crate::worker::executor::supervisor::ChildCommand;
use crate::worker_manifest::tests::{manifest, named, parsed};

fn one_isolated_child() -> Value {
    json!({
        "isolated": {
            "kind": "CHILDREN",
            "count": 1,
            "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
            "pool": {"min_size": 0, "max_size": 1, "pre_ping": false}
        },
        "shared_async": {"kind": "NO_CHILDREN"},
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 1},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_ms": 5000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

/// The manifest document of a worker of one isolated child on `url`, whose
/// child runs `command`.
pub(super) fn worker_document_on(url: &str, command: &ChildCommand) -> Value {
    let mut document = manifest(&json!({ "only": one_isolated_child() }), &named("only"));
    document["database"]["database_url"] = json!(url);
    document["database"]["pool_timeout_seconds"] = json!(10);
    document["claim"]["queues"] = json!({"kind": "DEFAULT"});
    document["claim"]["cluster_wide_cap"] = json!({"kind": "NO_LIMIT"});
    document["retention"]["queue_retention"] = json!({});
    document["child_launch"] = json!({
        "command": {
            "program": command.program.to_string_lossy(),
            "args": command.args.iter().map(|arg| arg.to_string_lossy()).collect::<Vec<_>>(),
        },
        "preload": {"kind": "NO_PRELOAD_PROGRAM"},
        "program": {"kind": "HOST"},
        "log_level": "INFO",
        "start_hook": {"kind": "NO_START_HOOK"}
    });
    document
}

/// The manifest of a worker of one isolated child on `url`, whose child
/// runs `command`.
fn worker_manifest_on(url: &str, command: &ChildCommand) -> crate::worker_manifest::WorkerManifest {
    parsed(&worker_document_on(url, command))
}

fn client_with_worker(url: &str, command: &ChildCommand) -> ClientCore {
    client_from(
        small_config(url),
        worker_manifest_on(url, command),
        empty_definitions(),
    )
}

/// A client that serves `manifest` on `config` with `definitions`.
pub(super) fn client_from(
    config: crate::core::config::PostgresConfig,
    manifest: crate::worker_manifest::WorkerManifest,
    definitions: crate::worker::from_manifest::AppDefinitions,
) -> ClientCore {
    let data = ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            crate::manifest::core_database_url(&config.database_url),
        ),
        app_databases: crate::core::config::app_databases::AppDatabasesManifest::try_from(
            BTreeMap::new(),
        )
        .expect("no app database is a valid set"),
        // The check builds the worker of the settings; this test gives the
        // manifest of the checked worker itself.
        worker: WorkerChoice::NoWorker,
        scheduler: crate::worker_manifest::SchedulerChoice::NoScheduler,
        telemetry: crate::client::TelemetrySettings {
            logs: crate::client::LogFormat::Text,
            metrics: crate::client::MetricsPort::Off,
            otlp_trace: crate::client::OtlpEndpoint::Off,
        },
        codec: crate::worker::from_manifest::AppCodec::PlainValues,
        sends_and_starts: SendsAndStarts::Allowed,
    };
    let connect = ConnectInputs::parse_config(config, crate::broker::PoolProfile::Producer)
        .expect("the settings parse");
    ClientCore::create(CheckedClient::for_test(
        crate::broker::client_family::ClientFamily::Rust,
        ClientConfig::of_checked(data, connect, CheckedWorker::Worker(Box::new(manifest))),
        definitions,
        app_code(),
    ))
}

#[tokio::test]
async fn a_client_with_no_worker_is_refused_with_worker_config_missing() {
    let client = ClientCore::create(checked_on(
        small_config("postgresql://u@127.0.0.1:1/none"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ));

    let refused = client
        .serve(CancellationToken::new())
        .await
        .expect_err("no worker is configured");

    assert_eq!(refused.code(), RefusalCode::WorkerConfigMissing);
    assert_eq!(refused.subject.call, CallName::Serve);
    assert!(matches!(
        refused.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::WorkerConfigMissing,
            ..
        }
    ));
}

#[tokio::test]
async fn a_worker_on_a_database_of_another_family_is_refused_with_a_deploy_error() {
    let database = TestDatabase::create().await;
    database
        .client()
        .execute(
            "UPDATE horsies.horsies_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("record another family");
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let client = client_with_worker(database.url(), &command);

    let refused = client
        .serve(CancellationToken::new())
        .await
        .expect_err("another family refuses the worker");

    assert_eq!(refused.code(), RefusalCode::DatabaseOfOtherClientFamily);
    assert_eq!(refused.subject.call, CallName::Serve);
    assert!(matches!(refused.kind, RefusalKind::Deploy(_)));
    database.drop().await;
}

#[tokio::test]
async fn serve_on_a_closed_client_is_the_client_used_after_close_defect() {
    let client = ClientCore::create(checked_on(
        small_config("postgresql://u@127.0.0.1:1/none"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ));
    let _closed = client.close().await;

    let panicked = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        client.serve(CancellationToken::new()),
    ))
    .await;

    let payload = panicked.expect_err("serve on a closed client panics");
    let defect = crate::refusal::defect_of_panic(
        payload,
        DefectSubject::Component(crate::refusal::CoreComponent::ClientHandle),
    );
    assert_eq!(defect.cause, DefectCause::ClientUsedAfterClose);
    assert_eq!(defect.subject, DefectSubject::Call(CallName::Serve));
}

/// A worker on an empty database installs the schema (an app never does),
/// writes the names of the notice handlers into its manifest, and stops on
/// its token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_on_an_empty_database_installs_the_schema_and_stops_on_its_token() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let client = client_with_worker(database.url(), &command);
    client
        .register_notice_handler(|set| {
            set.add_blocking::<FeedNotice>("audit".to_owned(), |_event| Ok(()))
        })
        .expect("the handler is registered");
    let stop = CancellationToken::new();
    let client = std::sync::Arc::new(client);
    let serving = tokio::spawn({
        let client = std::sync::Arc::clone(&client);
        let stop = stop.clone();
        async move { client.serve(stop).await }
    });

    let installed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let rows = database
                .client()
                .query_opt("SELECT version FROM horsies.horsies_migrations", &[])
                .await;
            if let Ok(Some(row)) = rows {
                break row.get::<_, i64>(0);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the worker installs the schema");
    assert_eq!(installed, BASELINE_MIGRATION_VERSION);
    stop.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(60), serving)
        .await
        .expect("the worker stops within its bound")
        .expect("the serve task ends")
        .expect("the worker started");
    assert_eq!(ended.cause, WorkerStopCause::StopSignal);
    assert!(ended.stopped_at <= chrono::Utc::now());
    assert!(
        client.take_notice_handlers().is_none(),
        "serve took the set"
    );
    database.drop().await;
}

/// A breaking migration that commits while the worker serves stops it at
/// once, and `serve` answers `DATABASE_SCHEMA_NEWER_THAN_CLIENT` with the
/// found, the client and the minimum versions as numbers. The stop token of
/// the caller was never cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_answers_the_schema_refusal_when_a_breaking_migration_commits_while_it_runs() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let client = std::sync::Arc::new(client_with_worker(database.url(), &command));
    let stop = CancellationToken::new();
    let serving = tokio::spawn({
        let client = std::sync::Arc::clone(&client);
        let stop = stop.clone();
        async move { client.serve(stop).await }
    });
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let rows = database
                .client()
                .query_opt("SELECT worker_id FROM horsies.horsies_workers", &[])
                .await;
            if let Ok(Some(_registered)) = rows {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the worker registers");
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES (2, 'breaking', now(), '\\x00'::bytea, 0, 2)",
            &[],
        )
        .await
        .expect("record a breaking version while the worker runs");
    let ended = tokio::time::timeout(Duration::from_secs(60), serving)
        .await
        .expect("the worker stops by itself within its bound")
        .expect("the serve task ends")
        .expect_err("serve answers the schema refusal");

    assert_eq!(ended.code(), RefusalCode::DatabaseSchemaNewerThanClient);
    assert_eq!(
        ended.detail.schema_versions(),
        crate::refusal::SchemaVersionFacts::Newer {
            found: 2,
            client: 1,
            minimum_compatible: 2,
        }
    );
    assert!(
        !stop.is_cancelled(),
        "the caller's token was never cancelled"
    );
    database.drop().await;
}
