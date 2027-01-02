//! `serve` against PostgreSQL: a client with no worker is refused; a closed
//! client is a defect; a worker on an empty database installs the schema,
//! takes the notice handlers and stops on its token.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{json, Value};

use super::*;
use crate::check::CheckedClient;
use crate::client::client_core::tests::{app_code, checked_on, empty_definitions, small_config};
use crate::client::{ClientConfig, ClientConfigData, ConnectInputs, SendsAndStarts, WorkerChoice};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::events::FeedNotice;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::{manifest, named, parsed};
use perennial_core_model::process_exit::{ExitDrain, ProcessExit};
use perennial_core_model::refusal::RefusalCode;
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::broker::registries::RegistrationError;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::executor::slots::scripted::{
    idle_child_recording_pid, idle_child_until_its_boots_fail,
};
use perennial_core_worker::worker::from_manifest::RegistrationRefused;
use perennial_core_worker::worker::liveness::SELF_STOPPED_BY_LIVENESS_EXIT_CODE;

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
        "drain_timeout_micros": 5_000_000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

/// The manifest document of a worker of one isolated child on `url`, whose
/// child runs `command`.
pub(super) fn worker_document_on(url: &str, command: &ChildCommand) -> Value {
    let mut document = manifest(&json!({ "only": one_isolated_child() }), &named("only"));
    document["database"]["database_url"] = json!(url);
    document["database"]["pool_timeout_micros"] = json!(10_000_000);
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
fn worker_manifest_on(
    url: &str,
    command: &ChildCommand,
) -> perennial_core_model::worker_manifest::WorkerManifest {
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
    config: perennial_core_model::core::config::PostgresConfig,
    manifest: perennial_core_model::worker_manifest::WorkerManifest,
    definitions: perennial_core_model::core::declarations::AppDefinitions,
) -> ClientCore {
    client_from_with_exit(config, manifest, definitions, ProcessExit::default())
}

/// A client that serves `manifest` on `config` with `definitions` and the
/// given self-stop process exit choice.
fn client_from_with_exit(
    config: perennial_core_model::core::config::PostgresConfig,
    manifest: perennial_core_model::worker_manifest::WorkerManifest,
    definitions: perennial_core_model::core::declarations::AppDefinitions,
    process_exit: ProcessExit,
) -> ClientCore {
    let data = ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url(&config.database_url),
        ),
        app_databases: BTreeMap::new(),
        // The check builds the worker of the settings; this test gives the
        // manifest of the checked worker itself.
        worker: WorkerChoice::NoWorker,
        scheduler: crate::client::SchedulerSettings::NoScheduler,
        telemetry: crate::client::TelemetrySettings {
            logs: crate::client::LogFormat::Text,
            metrics: crate::client::MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: crate::client::OtlpEndpoint::Off,
        },
        codec: perennial_core_model::core::declarations::AppCodec::PlainValues,
        sends_and_starts: SendsAndStarts::Allowed,
        process_exit,
        give_up_after: crate::client::GiveUpAfter::default(),
        sites: crate::client::ConfigSites::not_captured(),
    };
    let connect =
        ConnectInputs::parse_config(config, perennial_core_store::broker::PoolProfile::Producer)
            .expect("the settings parse");
    ClientCore::create(CheckedClient::for_test(
        perennial_core_model::core::client_family::ClientFamily::Rust,
        ClientConfig::of_checked(
            data,
            connect,
            perennial_core_model::core::config::app_databases::AppDatabases::none().manifest(),
            CheckedWorker::Worker(Box::new(manifest)),
        ),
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
    let database = perennial_core_store::test_support::installed_database().await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'PYTHON'",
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
    let defect = perennial_core_model::refusal::defect_of_panic(
        payload,
        DefectSubject::Component(perennial_core_model::refusal::CoreComponent::ClientHandle),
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
                .query_opt(
                    "SELECT version FROM perennial.perennial_migrations WHERE version = $1",
                    &[&expected_schema_version()],
                )
                .await;
            if let Ok(Some(row)) = rows {
                break row.get::<_, i64>(0);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the worker installs the schema");
    assert_eq!(installed, expected_schema_version());
    stop.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(60), serving)
        .await
        .expect("the worker stops within its bound")
        .expect("the serve task ends")
        .expect("the worker started");
    assert_eq!(ended.cause, WorkerStopCause::StopSignal);
    assert!(ended.stopped_at <= chrono::Utc::now());
    let refused = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
        client.register_notice_handler(|_set| Ok(()))
    }))
    .await;
    assert!(refused.is_err(), "serve ended the registration");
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
                .query_opt("SELECT worker_id FROM perennial.perennial_workers", &[])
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
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'breaking', now(), '\\x00'::bytea, 0, $1)",
            &[&(expected_schema_version() + 1)],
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
        ended.subject.target,
        perennial_core_model::refusal::SubjectTarget::SchemaVersions(
            perennial_core_model::refusal::SchemaVersions {
                found: 3,
                build: 2,
                oldest_served: Some(3),
            }
        )
    );
    assert!(
        !stop.is_cancelled(),
        "the caller's token was never cancelled"
    );
    database.drop().await;
}

/// The pid of the one child of the worker, in `pid_file`, once the worker
/// serves: the snapshot of its serve loop names a child process.
async fn child_of_the_serving_worker(database: &TestDatabase, pid_file: &str) -> libc::pid_t {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let row = database
                .client()
                .query_opt(
                    "SELECT 1 FROM perennial.perennial_worker_states \
                     WHERE child_process_count = 1 LIMIT 1",
                    &[],
                )
                .await;
            if let Ok(Some(_serving)) = row {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the worker serves with its child");
    std::fs::read_to_string(pid_file)
        .expect("the child wrote its pid")
        .trim()
        .parse()
        .expect("one child ran so far")
}

/// A worker whose child dies while it serves, and whose replacement children
/// end before they are ready, stops by itself, and `serve` answers the
/// refusal of the cause: the boot attempts that were used, or the start hook
/// that failed. Its process ends with the exit code of a deployment problem
/// and its supervisor sees it. The stop token of the caller was never
/// cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_answers_the_refusal_of_its_children_when_none_can_start_again_while_it_runs() {
    let hook_failed =
        perennial_core_worker::worker::executor::protocol::CHILD_HOOK_FAILED_EXIT_CODE;
    for (boot_exit, code) in [
        (3, RefusalCode::ChildBootAttemptsExhausted),
        (hook_failed, RefusalCode::ChildStartHookFailed),
    ] {
        let database = TestDatabase::create_empty().await;
        let dir = TestDir::new();
        let (pid_file, boot_failure) = (dir.file("child.pid"), dir.file("boot.failure"));
        let command =
            idle_child_until_its_boots_fail(Path::new(&pid_file), Path::new(&boot_failure));
        let client = client_with_worker(database.url(), &command);
        let stop = CancellationToken::new();
        let serving = tokio::spawn({
            let stop = stop.clone();
            async move { client.serve(stop).await }
        });
        let child = child_of_the_serving_worker(&database, &pid_file).await;

        std::fs::write(&boot_failure, boot_exit.to_string()).expect("make every boot fail");
        // SAFETY: SIGKILL to the child of this worker, which the worker has
        // not reaped: it serves.
        unsafe { libc::kill(child, libc::SIGKILL) };
        let refused = tokio::time::timeout(Duration::from_secs(60), serving)
            .await
            .expect("the worker stops by itself within its bound")
            .expect("the serve task ends")
            .expect_err("serve answers the refusal of its children");

        assert_eq!(refused.code(), code);
        assert!(matches!(refused.kind, RefusalKind::Deploy(_)));
        assert!(
            !stop.is_cancelled(),
            "the caller's token was never cancelled"
        );
        database.drop().await;
    }
}

const SERVE_EXIT_PROBE_ENV: &str = "PERENNIAL_TEST_SERVE_PROCESS_EXIT_PROBE";
const SERVE_EXIT_URL_ENV: &str = "PERENNIAL_TEST_SERVE_PROCESS_EXIT_URL";
const SERVE_EXIT_PROBE_TEST: &str = "client::serve::tests::serve_self_stop_exit_probe";
const STANDARD_ATEXIT_MARKER: &str = "SERVE_SELF_STOP_STANDARD_ATEXIT";
const IMMEDIATE_DRAIN_MARKER: &str = "SERVE_SELF_STOP_IMMEDIATE_DRAIN";

extern "C" fn serve_probe_atexit() {
    let _written = writeln!(std::io::stdout(), "{STANDARD_ATEXIT_MARKER}");
    let _flushed = std::io::stdout().flush();
}

/// Probe process for `worker_self_stop_uses_configured_process_exit`: registers
/// an `atexit` handler and serves a worker with the requested `ProcessExit`.
/// Returns immediately unless `SERVE_EXIT_PROBE_ENV` is set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_self_stop_exit_probe() {
    let Some(form) = std::env::var_os(SERVE_EXIT_PROBE_ENV) else {
        return;
    };
    let url = std::env::var(SERVE_EXIT_URL_ENV).expect("the probe receives a database URL");
    let process_exit = match form.to_str() {
        Some("standard") => ProcessExit::Standard,
        Some("immediate-output") => ProcessExit::Immediate(ExitDrain::OutputOnly),
        Some("immediate-host") => ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(|| {
            let _written = write!(std::io::stdout(), "{IMMEDIATE_DRAIN_MARKER}");
        }))),
        other => panic!("unknown serve exit probe form {other:?}"),
    };
    // SAFETY: `serve_probe_atexit` takes no arguments and only writes to stdout.
    let registered = unsafe { libc::atexit(serve_probe_atexit) };
    assert_eq!(registered, 0, "atexit refused the handler");
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let mut document = worker_document_on(&url, &command);
    document["recovery"]["beat_interval_micros"] = json!(1_000_000);
    document["recovery"]["self_stop_after_micros"] = json!(5_000_000);
    let client = client_from_with_exit(
        small_config(&url),
        parsed(&document),
        empty_definitions(),
        process_exit,
    );
    let outcome = client.serve(CancellationToken::new()).await;
    panic!("the worker should have self-stopped the process, got {outcome:?}");
}

async fn run_serve_exit_probe(form: &str) -> (Option<i32>, String) {
    let database = perennial_core_store::test_support::installed_database().await;
    let child = Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            SERVE_EXIT_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SERVE_EXIT_PROBE_ENV, form)
        .env(SERVE_EXIT_URL_ENV, database.url())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the probe process starts");

    let registered = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = database
                .client()
                .query_opt("SELECT worker_id FROM perennial.perennial_workers", &[])
                .await;
            if let Ok(Some(_row)) = rows {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        registered.is_ok(),
        "the probe worker ({form}) did not register within 30s"
    );

    let _marked = database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at)",
            &[],
        )
        .await
        .expect("marking the worker dead triggers DeclaredDead self-stop");

    let output = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(move || child.wait_with_output()),
    )
    .await
    .expect("the probe worker self-stopped within 30s")
    .expect("the wait task joined")
    .expect("the probe output is read");

    database.drop().await;
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
    )
}

/// A worker started via `ClientCore::serve` ends its process through the
/// `ProcessExit` configured on `ClientConfigData`: `Standard` runs exit
/// handlers, `Immediate(OutputOnly)` skips exit handlers, and
/// `Immediate(WithHost)` runs the host drain and skips exit handlers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_self_stop_uses_each_configured_process_exit_choice() {
    let (std_code, std_out) = run_serve_exit_probe("standard").await;
    assert_eq!(std_code, Some(SELF_STOPPED_BY_LIVENESS_EXIT_CODE));
    assert!(
        std_out.contains(STANDARD_ATEXIT_MARKER),
        "Standard exit must run atexit handlers: {std_out}"
    );
    assert!(
        !std_out.contains(IMMEDIATE_DRAIN_MARKER),
        "Standard exit must not run a host drain: {std_out}"
    );

    let (out_code, out_stdout) = run_serve_exit_probe("immediate-output").await;
    assert_eq!(out_code, Some(SELF_STOPPED_BY_LIVENESS_EXIT_CODE));
    assert!(
        !out_stdout.contains(STANDARD_ATEXIT_MARKER),
        "Immediate(OutputOnly) must skip atexit handlers: {out_stdout}"
    );

    let (host_code, host_out) = run_serve_exit_probe("immediate-host").await;
    assert_eq!(host_code, Some(SELF_STOPPED_BY_LIVENESS_EXIT_CODE));
    assert!(
        host_out.contains(IMMEDIATE_DRAIN_MARKER),
        "Immediate(WithHost) must run the host drain: {host_out}"
    );
    assert!(
        !host_out.contains(STANDARD_ATEXIT_MARKER),
        "Immediate(WithHost) must skip atexit handlers: {host_out}"
    );
}

/// The stored check of the limit cycle reads the versions of every build that
/// registered, so it can refuse a worker start that the check of its own
/// definitions passed. The refusal has a deploy code of its own and names the cycle.
#[test]
fn a_worker_start_that_a_limit_cycle_with_another_build_refuses_names_the_cycle() {
    const CYCLE: &str = "lim.orders -> lim.mail -> lim.orders";
    let refused = start_refusal(WorkerStartRefused::Registration(
        RegistrationRefused::Refused(RegistrationError::RunLimitWaitCycle {
            cycle: CYCLE.to_owned(),
        }),
    ));

    assert_eq!(
        refused.kind,
        RefusalKind::Deploy(
            perennial_core_model::catalog::DeployCode::RunLimitWaitCycleWithAnotherBuild
        )
    );
    assert!(refused.detail.as_str().contains(CYCLE), "{refused:?}");
}

#[test]
fn a_lost_reply_of_the_worker_registration_is_a_transient_refusal_and_no_defect() {
    use perennial_core_db::db::{CancelRequestOutcome, StatementFailure, UnknownOutcomeCause};
    use perennial_core_model::catalog::TransientCode;
    use perennial_core_operations::client_calls::refusal_of::RefusalOf;

    let lost = StatementFailure::OutcomeUnknown {
        statement: "register_worker",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(1),
            grace: Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    };
    match lost.failure(&SERVE_SITE) {
        Failure::Refused { kind, .. } => assert_eq!(
            kind,
            RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
        ),
        Failure::Defect(defect) => panic!("a defect was raised: {defect:?}"),
    }
}

#[test]
fn a_worker_logs_each_finding_of_its_config_as_one_warning_with_its_remedy() {
    use crate::check::{
        CheckProblem, CheckProblemCode, CheckSeverity, NoSourceCause, ProblemLocation,
    };
    let finding = CheckProblem::new(
        CheckProblemCode::WorkerHasNoScheduler,
        CheckSeverity::Finding,
        "worker profile w",
        "the detail",
        ProblemLocation::no_source(NoSourceCause::NotCaptured),
    );
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _default = capture.set_default();

    warn_of_findings(&[]);
    assert!(capture.events().is_empty());
    warn_of_findings(std::slice::from_ref(&finding));

    let [event]: [perennial_core_store::test_support::CapturedEvent; 1] =
        capture.events().try_into().expect("one warning");
    assert_eq!(event.level, tracing::Level::WARN);
    assert_eq!(
        event.message,
        format!(
            "[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile w): the detail. Fix: {}",
            finding.remedy()
        )
    );
}
