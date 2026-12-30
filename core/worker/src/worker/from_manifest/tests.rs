//! The worker builder on PostgreSQL 18.2 with scripted children (real
//! processes): a task sent to a worker built from a manifest and the app's
//! definitions runs in a child and ends completed with its output; the boot
//! runs its steps in their order; a database that refuses the connect is
//! tried again and the start ends with its typed refusal. Pure tests of the
//! conversion of a begun attempt and of the worker's capabilities.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::boot::{capabilities_of, end_batch_options_of, plan_of};
use super::claimed::{child_run_of, child_run_of_cached, claimed_task_of, ChildRun, QueueNames};
use super::*;
use crate::worker::backoff::StartRetrySchedule;
use crate::worker::claim_pass::PreparedBegunAttempt;
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, idle_child_recording_pid, process_ended,
};
use crate::worker::executor::slots::PoolStopReport;
use crate::worker::executor::supervisor::SpawnerStopReport;
use crate::worker::runner_beats::FnSelfStopHook;
use crate::worker::worker::EndsAtStop;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::retry::StoredOptions;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_model::model_test_support::worker_manifests::{manifest, named};
use perennial_core_operations::client_calls::attempt::AttemptApp;
use perennial_core_store::broker::claims::ReplacedAttempt;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::broker::history_reads::read_task_run_end;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::reads::detail::{DecodedValue, TaskReadOutcome};
use perennial_core_store::history::reads::result::TaskEndRead;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::test_support::TestDatabase;

/// The longest wait for the worker to register and open its partitions.
pub(super) const BOOT_WAIT: Duration = Duration::from_secs(60);
/// The longest wait for the end of the sent task.
pub const END_WAIT: Duration = Duration::from_secs(60);
/// The longest wait for the stop of the worker.
pub(super) const STOP_WAIT: Duration = Duration::from_secs(60);
/// The longest wait for the server to drop the connections of a stopped
/// worker.
pub(super) const CONNECTIONS_GONE_WAIT: Duration = Duration::from_secs(10);
/// The pause between two reads of a polled state.
pub const POLL: Duration = Duration::from_millis(50);

pub(super) const TASK_NAME: &str = "app.tasks.echo";
const PROFILE_NAME: &str = "one_isolated";

/// A profile of one isolated child with no recycle limit.
pub(super) fn one_isolated_child() -> Value {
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

/// The manifest of a worker of [`one_isolated_child`] on `url` that serves
/// the default queue, whose children run `command`.
pub(super) fn worker_manifest_on(url: &str, command: &ChildCommand) -> WorkerManifest {
    parsed(&worker_document_on(url, command))
}

/// The manifest text of [`worker_manifest_on`], as JSON, for a test that
/// changes a section.
pub(super) fn worker_document_on(url: &str, command: &ChildCommand) -> Value {
    let mut document = manifest(
        &json!({ PROFILE_NAME: one_isolated_child() }),
        &named(PROFILE_NAME),
    );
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

pub(super) fn task_class() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }
}

/// The definitions of an app of one isolated task on the default queue.
pub(super) fn definitions() -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: vec![task_class()],
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: TASK_NAME.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
            published_value_names: Vec::new(),
        }],
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// The start of a worker of `manifest`, whose self-stop sets `stopped`.
pub(super) fn start_of(manifest: WorkerManifest, stopped: &Arc<AtomicBool>) -> WorkerStart {
    let stopped = Arc::clone(stopped);
    WorkerStart {
        manifest,
        definitions: definitions(),
        family: ClientFamily::Rust,
        codec: AppCodec::PlainValues,
        self_stop: Arc::new(FnSelfStopHook(move |_trigger| {
            stopped.store(true, Ordering::Release);
        })),
        app: AttemptApp::NoClient,
        served_app: ServedApp::NoClient,
    }
}

/// Polls `reached` every [`POLL`] until it holds; fails the test after
/// `bound`.
pub(super) async fn until<F, Fut>(what: &str, bound: Duration, mut reached: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let waited = tokio::time::timeout(bound, async {
        while !reached().await {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what} within {bound:?}");
}

/// The id of the registered task retention class, once the worker
/// registered its definitions: a prepared database has the class before.
pub async fn registered_class(database: &TestDatabase) -> i16 {
    tokio::time::timeout(BOOT_WAIT, async {
        loop {
            let row = database
                .client()
                .query_opt(
                    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
                     WHERE family = 1 AND kind = 1 AND period_days = 14 \
                       AND EXISTS (SELECT 1 FROM perennial.perennial_workers)",
                    &[],
                )
                .await;
            match row {
                Ok(Some(row)) => break row.get::<_, i16>(0),
                Ok(None) | Err(_) => tokio::time::sleep(POLL).await,
            }
        }
    })
    .await
    .expect("the worker registers its definitions within the boot wait")
}

/// The end of the task run `task_run_id`, once it ended.
pub async fn ended_run(
    pool: &CorePool,
    task_run_id: Uuid,
) -> perennial_core_store::history::reads::detail::TaskRunEndRecord {
    tokio::time::timeout(END_WAIT, async {
        loop {
            let read = read_task_run_end(pool, StatementLog::Off, task_run_id, None, None, None)
                .await
                .expect("read the end");
            match read {
                TaskReadOutcome::Found(TaskEndRead::Ended(record)) => break *record,
                TaskReadOutcome::Found(TaskEndRead::Pending { .. })
                | TaskReadOutcome::Absent { .. } => tokio::time::sleep(POLL).await,
            }
        }
    })
    .await
    .expect("the task run ends within the end wait")
}

/// Sends one task of [`TASK_NAME`] with `input` once the partitions of its
/// class are open (the send is refused `IdRangeNotOpen` until the worker's
/// coverage pass ran).
pub(super) async fn send_when_open(pool: &CorePool, class: i16, input: &[u8]) -> Uuid {
    send_named_when_open(pool, TASK_NAME, class, input).await
}

/// Sends one task of `task_name` with `input` once the partitions of its
/// class are open, as [`send_when_open`] does.
pub async fn send_named_when_open(
    pool: &CorePool,
    task_name: &str,
    class: i16,
    input: &[u8],
) -> Uuid {
    send_item_when_open(pool, &TaskSendItem::new(task_name, class, input.to_vec())).await
}

/// Sends `item` once the partitions of its class are open, as
/// [`send_when_open`] does.
pub async fn send_item_when_open(pool: &CorePool, item: &TaskSendItem) -> Uuid {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare");
    let sent = tokio::time::timeout(BOOT_WAIT, async {
        loop {
            match send_task(
                pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            {
                Err(SendTaskError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                other => break other.expect("the send writes"),
            }
        }
    })
    .await
    .expect("the partitions open within the boot wait");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// The connections to the test database besides the one of the test.
pub(super) async fn other_connections(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        )
        .await
        .expect("read the connections")
        .get(0)
}

pub(super) fn recorded_pid(pid_file: &Path) -> libc::pid_t {
    std::fs::read_to_string(pid_file)
        .expect("the child wrote its pid")
        .trim()
        .parse()
        .expect("a pid")
}

/// A worker built from a manifest and definitions on a fresh database runs
/// a sent task in a real child process: the task run ends completed with
/// the output of the child, and the graceful stop leaves no child process,
/// no connection of the worker and no end in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_built_from_a_manifest_runs_a_sent_task_in_a_child_and_stops_clean() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = start_of(worker_manifest_on(database.url(), &command), &self_stopped);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(run_worker(start, stop.clone()));

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task_run_id = send_when_open(&pool, class, br#"{"n":1}"#).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    assert_eq!(record.result, Some(DecodedValue::Decoded(b"7".to_vec())));
    let child_pid = recorded_pid(Path::new(&pid_file));

    stop.cancel();
    let run = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("the worker stops within its bound")
        .expect("the worker task ends")
        .expect("the worker started");
    let WorkerRunEnd::Stopped(stopped) = run else {
        panic!("the worker served before its stop: {run:?}");
    };
    assert_eq!(stopped.children.report, PoolStopReport::Drained);
    assert_eq!(stopped.end_path.ends, EndsAtStop::AllSettled);
    assert_eq!(stopped.spawner, SpawnerStopReport::AllReaped);
    assert!(process_ended(child_pid), "the child {child_pid} ended");
    until(
        "the worker's connections are gone",
        CONNECTIONS_GONE_WAIT,
        || {
            let database = &database;
            async move { other_connections(database).await == 0 }
        },
    )
    .await;
    assert!(
        !self_stopped.load(Ordering::Acquire),
        "no liveness self-stop"
    );
    database.drop().await;
}

/// The boot runs its steps in their order: the memory fit, the database
/// start, the connection fit, the registration, the beats, the coverage
/// pass, the relays, the stop notice subscription, the children, then the
/// worker serves.
#[tokio::test]
async fn the_boot_runs_its_steps_in_their_order() {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = start_of(worker_manifest_on(database.url(), &command), &self_stopped);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(run_worker(start, stop.clone()));
    let steps = || -> Vec<String> {
        capture
            .events()
            .into_iter()
            .filter(|event| event.target == WORKER_BOOT)
            .filter_map(|event| event.field("step").map(str::to_owned))
            .collect()
    };
    until("the worker serves", BOOT_WAIT, || {
        let served = steps()
            .iter()
            .any(|step| step == BootStep::Serving.as_str());
        async move { served }
    })
    .await;

    stop.cancel();
    let run = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("the worker stops within its bound")
        .expect("the worker task ends")
        .expect("the worker started");
    assert!(matches!(run, WorkerRunEnd::Stopped(_)), "{run:?}");
    let expected: Vec<&str> = [
        BootStep::MemoryFit,
        BootStep::DatabaseStart,
        BootStep::ConnectionFit,
        BootStep::Registration,
        BootStep::BeatRuntime,
        BootStep::PartitionCoverage,
        BootStep::AppOutboxRelays,
        BootStep::Notices,
        BootStep::Children,
        BootStep::Serving,
    ]
    .into_iter()
    .map(BootStep::as_str)
    .collect();
    assert_eq!(steps(), expected);
    database.drop().await;
}

/// An unreachable separate app database whose relay polls does not refuse the
/// worker boot: the boot report names `APP_DATABASE_UNREACHABLE`, the worker
/// serves, and its snapshot names no relay without a LISTEN.
#[tokio::test]
async fn an_unreachable_app_database_does_not_refuse_the_boot_and_the_report_names_its_outcome() {
    let wake = json!({"kind": "POLL", "every_micros": 10_000_000_u64});
    assert_the_worker_serves_beside_an_unreachable_app_database(wake, &[]).await;
}

/// The same with a relay that listens: the worker serves, the relay polls, and
/// the snapshot of the worker names its app database.
#[tokio::test]
async fn an_unreachable_app_database_whose_relay_listens_does_not_refuse_the_boot() {
    let wake = json!({"kind": "LISTEN_ON_DATABASE_URL"});
    assert_the_worker_serves_beside_an_unreachable_app_database(wake, &["orders"]).await;
}

async fn assert_the_worker_serves_beside_an_unreachable_app_database(
    relay_wake: serde_json::Value,
    without_listen: &[&str],
) {
    let capture = LogCapture::new();
    let _guard = capture.set_default();
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let command = idle_child_recording_pid(Path::new(&dir.file("child.pid")));
    // Nothing listens on port 1.
    let unreachable = "postgresql://user@127.0.0.1:1/orders";
    let mut document = worker_document_on(database.url(), &command);
    document["app_databases"] = json!({
        "orders": {
            "kind": "SEPARATE",
            "database_url": unreachable,
            "schema": "public",
            "relay_wake": relay_wake
        }
    });
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = start_of(parsed(&document), &self_stopped);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(run_worker(start, stop.clone()));
    let served = || -> bool {
        capture.events().into_iter().any(|event| {
            event.target == WORKER_BOOT && event.field("step") == Some(BootStep::Serving.as_str())
        })
    };
    until("the worker serves", BOOT_WAIT, || {
        let served = served();
        async move { served }
    })
    .await;
    until(
        "the snapshot names the relays without a LISTEN",
        BOOT_WAIT,
        || async {
            let stored: Vec<Vec<String>> = database
                .client()
                .query(
                    "SELECT app_databases_without_listen FROM perennial.perennial_worker_states \
                 ORDER BY snapshot_at DESC LIMIT 1",
                    &[],
                )
                .await
                .expect("read the snapshots")
                .iter()
                .map(|row| row.get(0))
                .collect();
            stored.iter().any(|names| names == without_listen)
        },
    )
    .await;

    stop.cancel();
    let run = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("the worker stops within its bound")
        .expect("the worker task ends")
        .expect("the worker started");
    assert!(matches!(run, WorkerRunEnd::Stopped(_)), "{run:?}");
    let report = capture
        .events()
        .into_iter()
        .find(|event| {
            event.target == WORKER_BOOT
                && event.field("database") == Some("orders")
                && event.field("outcome").is_some()
        })
        .expect("the boot report records the app database check");
    assert_eq!(report.field("outcome"), Some("APP_DATABASE_UNREACHABLE"));
    database.drop().await;
}

/// A database that refuses the connect is tried again by the start rule,
/// and the start ends with its typed refusal once the retries are used.
#[tokio::test]
async fn a_database_that_refuses_the_connect_is_tried_again_and_the_start_is_refused() {
    let command = idle_child_recording_pid(Path::new("/nonexistent/child.pid"));
    let manifest = worker_manifest_on("postgresql://perennial@127.0.0.1:1/perennial", &command);
    let self_stopped = Arc::new(AtomicBool::new(false));
    let schedule = StartRetrySchedule::of_values(
        Duration::from_millis(10),
        Duration::from_millis(20),
        std::num::NonZeroU32::new(2).expect("2 is not zero"),
    );

    let refused = tokio::time::timeout(
        STOP_WAIT,
        run_worker_with(
            start_of(manifest, &self_stopped),
            &schedule,
            LoopFault::default(),
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the start ends within its bound")
    .expect_err("the start is refused");

    let WorkerStartRefused::DatabaseStart(DatabaseStartFailed::RetriesUsed { attempts, last }) =
        refused
    else {
        panic!("expected the retries used, got {refused}");
    };
    assert_eq!(attempts.get(), 3, "the first connect and two retries");
    assert!(last.is_retryable(), "{last}");
}

/// The test installs a span sink, which is one for the whole process, so it runs in its own.
#[cfg(test)]
mod span_sink_tests {
    use super::*;
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess =
        OwnProcess::of_module("worker::from_manifest::tests::span_sink_tests", "sw_");

    #[test]
    fn the_test_with_a_span_sink_runs_in_a_process_of_its_own() {
        OWN_PROCESS.run_module();
    }

    /// A worker boot with a trace endpoint installs the hierarchy sink before
    /// any step, so the worker parent and its reaper emit spans.
    #[tokio::test]
    async fn a_worker_boot_with_a_trace_endpoint_installs_the_span_sink() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let _captured = perennial_core_telemetry::telemetry::hierarchy::capture_into();
        assert_eq!(
            perennial_core_telemetry::telemetry::hierarchy::installed_endpoint(),
            None
        );
        let command = idle_child_recording_pid(Path::new("/nonexistent/child.pid"));
        let mut manifest =
            worker_manifest_on("postgresql://perennial@127.0.0.1:1/perennial", &command);
        let endpoint = perennial_core_model::client_settings::app_settings::OtlpEndpointText::new(
            "http://127.0.0.1:1/v1/traces".to_owned(),
        )
        .expect("an endpoint");
        manifest.worker_ended_spans =
            perennial_core_model::worker_manifest::WorkerEndedSpans::MakeSpans {
                endpoint: endpoint.clone(),
            };
        let self_stopped = Arc::new(AtomicBool::new(false));
        let schedule = StartRetrySchedule::of_values(
            Duration::from_millis(10),
            Duration::from_millis(20),
            std::num::NonZeroU32::new(1).expect("1 is not zero"),
        );
        let refused = tokio::time::timeout(
            STOP_WAIT,
            run_worker_with(
                start_of(manifest, &self_stopped),
                &schedule,
                LoopFault::default(),
                CancellationToken::new(),
            ),
        )
        .await
        .expect("the start ends within its bound")
        .expect_err("the start is refused");
        assert!(matches!(
            refused,
            WorkerStartRefused::DatabaseStart(DatabaseStartFailed::RetriesUsed { .. })
        ));
        assert_eq!(
            perennial_core_telemetry::telemetry::hierarchy::installed_endpoint().as_deref(),
            Some(endpoint.as_str())
        );
    }
}

/// A begun attempt reaches the pools as its claimed task and input text;
/// an input that is not UTF-8 reaches no child.
#[test]
fn a_begun_attempt_becomes_the_claimed_task_of_its_queue_and_class() {
    let attempt = begun_attempt();
    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());

    let ChildRun::Ready(claimed) = child_run_of(&attempt, br#"{"n":1}"#.to_vec(), &queues) else {
        panic!("a UTF-8 input reaches a child");
    };
    assert_eq!(claimed.input.as_str(), r#"{"n":1}"#);
    assert_eq!(claimed.task.task_id, attempt.task_run_id);
    assert_eq!(claimed.task.queue_name, "default");
    assert_eq!(claimed.task.execution, ExecutionMode::SharedAsync);
    assert_eq!(claimed.task.workflow, RunWorkflow::NotInWorkflow);
    assert_eq!(claimed.task.retry.retry_count, 1);
    assert_eq!(claimed.task.retry.max_retries, 2);
    assert!(matches!(
        claimed.task.options,
        StoredOptions::Readable { .. }
    ));
    assert_eq!(
        child_run_of(&attempt, vec![0xff, 0xfe], &queues),
        ChildRun::InputNotText
    );
}

/// The claimed task of an attempt that `attempt` describes, on the queue of
/// `begun_attempt`.
fn claimed_workflow_of(attempt: &PreparedBegunAttempt) -> RunWorkflow {
    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    claimed_task_of(attempt, &queues).workflow
}

/// A node of a workflow run is claimed with its workflow run, its step
/// number and the root of its tree: the run frames and the span of the run
/// name them.
#[test]
fn a_claim_of_a_workflow_node_names_its_workflow_run_step_number_and_tree_root() {
    let workflow_id = Uuid::from_u128(0x1111);
    let root_id = Uuid::from_u128(0x2222);
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(workflow_id),
        step_seq: Some(4),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(root_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };

    assert_eq!(
        claimed_workflow_of(&attempt),
        RunWorkflow::InWorkflow {
            workflow_id,
            step_seq: perennial_core_model::events::StepNumber::try_from(4)
                .expect("4 is a step number"),
            root_workflow_id: root_id,
        }
    );
}

/// A node of a child workflow names the root of the whole tree, not its own
/// workflow run.
#[test]
fn a_claim_of_a_node_of_a_child_workflow_names_the_root_of_the_tree() {
    let child_workflow = Uuid::from_u128(0x3333);
    let root_id = Uuid::from_u128(0x2222);
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(child_workflow),
        step_seq: Some(1),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(root_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };

    let RunWorkflow::InWorkflow {
        workflow_id,
        root_workflow_id,
        ..
    } = claimed_workflow_of(&attempt)
    else {
        panic!("a node of a child workflow is in a workflow");
    };
    assert_eq!(workflow_id, child_workflow);
    assert_eq!(root_workflow_id, root_id);
}

/// A task run that names no workflow run and no step number is outside every
/// workflow.
#[test]
fn a_claim_of_a_plain_task_is_outside_every_workflow() {
    assert_eq!(
        claimed_workflow_of(&begun_attempt()),
        RunWorkflow::NotInWorkflow
    );
}

/// The claim statement writes the workflow run and the step number
/// together, and the tree of a node is rooted at a workflow run: a claim
/// whose three values do not fit is a defect, with subject and cause.
#[test]
#[should_panic(expected = "do not describe one workflow node")]
fn a_claim_with_a_workflow_run_and_no_step_number_is_a_defect() {
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(Uuid::from_u128(0x1111)),
        step_seq: None,
        tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(
            Uuid::from_u128(0x2222),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };
    let _workflow = claimed_workflow_of(&attempt);
}

#[test]
#[should_panic(expected = "do not describe one workflow node")]
fn a_claim_with_a_step_number_and_no_workflow_run_is_a_defect() {
    let attempt = PreparedBegunAttempt {
        workflow_run_id: None,
        step_seq: Some(2),
        ..begun_attempt()
    };
    let _workflow = claimed_workflow_of(&attempt);
}

#[test]
#[should_panic(expected = "do not describe one workflow node")]
fn a_claim_of_a_workflow_node_with_a_task_run_as_tree_root_is_a_defect() {
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(Uuid::from_u128(0x1111)),
        step_seq: Some(2),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            42,
        )),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };
    let _workflow = claimed_workflow_of(&attempt);
}

/// The first step of a run has number 1, so no node has step number 0.
#[test]
#[should_panic(expected = "step number 0 of its workflow node is below 1")]
fn a_claim_of_a_workflow_node_with_step_number_zero_is_a_defect() {
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(Uuid::from_u128(0x1111)),
        step_seq: Some(0),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(
            Uuid::from_u128(0x2222),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };
    let _workflow = claimed_workflow_of(&attempt);
}

#[test]
#[should_panic(expected = "step number -1 of its workflow node is below 1")]
fn a_claim_of_a_workflow_node_with_a_negative_step_number_is_a_defect() {
    let attempt = PreparedBegunAttempt {
        workflow_run_id: Some(Uuid::from_u128(0x1111)),
        step_seq: Some(-1),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(
            Uuid::from_u128(0x2222),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        ..begun_attempt()
    };
    let _workflow = claimed_workflow_of(&attempt);
}

/// The claim carries the first task run of the operation chain to the body:
/// the run itself for a first run, and the root of the rerun chain for a
/// rerun. The body gives it as its operation key, as a read of the run does.
#[test]
fn a_claimed_task_carries_the_chain_root_of_its_row_as_its_operation_key() {
    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    let first = begun_attempt();
    assert_eq!(
        claimed_task_of(&first, &queues).operation_chain_root,
        first.task_run_id
    );
    let root = Uuid::from_u128(7);
    let rerun = PreparedBegunAttempt {
        rerun_root_task_run_id: Some(root),
        ..begun_attempt()
    };
    assert_eq!(claimed_task_of(&rerun, &queues).operation_chain_root, root);
}

/// The lineage of the begun attempt (its rerun epoch, its origin and its root
/// origin) reaches the claimed task and, with it, the run frame.
#[test]
fn a_claimed_task_carries_the_lineage_of_its_row() {
    use perennial_core_model::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch};

    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    let lineage = AttemptLineage::new(
        RerunEpoch::of_stored(Some(9)).expect("an epoch"),
        AttemptOrigin::SentByCaller,
        AttemptOrigin::SentByCaller,
    );
    let attempt = PreparedBegunAttempt {
        lineage: lineage.clone(),
        ..begun_attempt()
    };
    assert_eq!(claimed_task_of(&attempt, &queues).lineage, lineage);
}

/// Options that are not UTF-8 read as unreadable, so the child refuses the
/// task with no task code run.
#[test]
fn options_that_are_not_text_read_as_unreadable() {
    let attempt = PreparedBegunAttempt {
        options_encoded: vec![0xff],
        ..begun_attempt()
    };
    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    let ChildRun::Ready(claimed) = child_run_of(&attempt, b"{}".to_vec(), &queues) else {
        panic!("a UTF-8 input reaches a child");
    };
    assert!(matches!(
        claimed.task.options,
        StoredOptions::Unreadable { .. }
    ));
}

/// A stored carrier within the frame's bound that is one JSON object of
/// texts reaches the claimed task. A stored text over the bound, and one
/// that is not an object of texts, were not written by a send: the attempt
/// claims with no carrier.
#[test]
fn a_stored_trace_carrier_reaches_the_task_only_within_its_bound_and_shape() {
    use perennial_core_model::events::{RunTrace, MAX_EVENT_TRACE_CARRIER_CHARS};

    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    let trace_of = |stored: String| {
        let attempt = PreparedBegunAttempt {
            trace_carrier: Some(stored),
            ..begun_attempt()
        };
        let ChildRun::Ready(claimed) = child_run_of(&attempt, b"{}".to_vec(), &queues) else {
            panic!("a UTF-8 input reaches a child");
        };
        claimed.task.trace
    };
    let within = r#"{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}"#;
    let over = format!(r#"{{"k":"{}"}}"#, "v".repeat(MAX_EVENT_TRACE_CARRIER_CHARS));

    assert!(matches!(
        trace_of(within.to_owned()),
        RunTrace::Carrier { text } if text.as_str() == within
    ));
    assert_eq!(trace_of(over), RunTrace::NoCarrier);
    assert_eq!(trace_of("[1,2]".to_owned()), RunTrace::NoCarrier);
    assert_eq!(trace_of(r#"{"k":1}"#.to_owned()), RunTrace::NoCarrier);
}

/// A stored carrier that is not one JSON object of texts gives the run no
/// carrier, and the log line names the task run.
#[test]
fn a_stored_carrier_that_is_not_an_object_of_texts_gives_no_parent_and_logs_the_task_run() {
    use perennial_core_model::events::RunTrace;
    use perennial_core_store::test_support::LogCapture;

    let queues = QueueNames::of_registered(&[("default".to_owned(), 3_i16)].into_iter().collect());
    for stored in [
        "[1,2]",
        "7",
        "not json",
        r#"{"a":"1","a":"2"}"#,
        r#"{"a":1}"#,
        r#"{"a":"1""#,
    ] {
        let capture = LogCapture::new();
        let _default = capture.set_default();
        let attempt = PreparedBegunAttempt {
            trace_carrier: Some(stored.to_owned()),
            ..begun_attempt()
        };
        let ChildRun::Ready(claimed) = child_run_of(&attempt, b"{}".to_vec(), &queues) else {
            panic!("a UTF-8 input reaches a child");
        };
        assert_eq!(claimed.task.trace, RunTrace::NoCarrier, "{stored}");
        let lines = capture.lines_starting(
            tracing::Level::WARN,
            "the stored trace carrier of the task run is not one JSON object of texts",
        );
        assert_eq!(lines.len(), 1, "{stored}: {lines:?}");
        assert_eq!(
            lines[0].field("task_run_id"),
            Some(attempt.task_run_id.to_string().as_str()),
            "{stored}"
        );
    }
}

/// The capabilities name the execution modes of the worker's children, one
/// stored code each.
#[test]
fn the_capabilities_name_the_modes_of_the_children() {
    let command = idle_child_recording_pid(Path::new("/nonexistent/child.pid"));
    let plan = plan_of(
        &worker_manifest_on("postgresql://perennial@127.0.0.1:1/perennial", &command),
        &definitions(),
        &ServedApp::NoClient,
    )
    .unwrap_or_else(|refused| panic!("the manifest plans: {refused}"));
    assert_eq!(capabilities_of(&plan.selected), vec![1]);
}

/// The attempt-end writes of the worker carry the stored value limit that
/// its definitions declare, not the engine maximum: a worker registered with
/// 64 KiB ends a larger result as `RESULT_TOO_LARGE`.
#[test]
fn the_end_writes_of_the_worker_carry_the_declared_stored_value_limit() {
    const REGISTERED_LIMIT: i64 = 65_536;
    let command = idle_child_recording_pid(Path::new("/nonexistent/child.pid"));
    let mut registered = definitions();
    registered.cluster_settings.stored_value_limit =
        perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
            REGISTERED_LIMIT,
        );
    let plan = plan_of(
        &worker_manifest_on("postgresql://perennial@127.0.0.1:1/perennial", &command),
        &registered,
        &ServedApp::NoClient,
    )
    .unwrap_or_else(|refused| panic!("the manifest plans: {refused}"));
    let options = end_batch_options_of(&plan);
    assert_eq!(
        options.effective_stored_value_limit(),
        usize::try_from(REGISTERED_LIMIT).expect("the limit is positive")
    );
}

fn begun_attempt() -> PreparedBegunAttempt {
    let at = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    PreparedBegunAttempt {
        hold: crate::worker::held_claims::HeldClaims::default().hold(Uuid::from_u128(42), 5),
        task_run_id: Uuid::from_u128(42),
        worker_id: 1,
        claim_generation: 5,
        attempt: 2,
        max_attempts: 3,
        replaced_attempt: ReplacedAttempt::Ended {
            seat_end: SeatEndCode::BodyEnded,
        },
        origin: 1,
        retention_class_id: 1,
        route_id: 9,
        queue_id: 3,
        execution_mode: ExecutionMode::SharedAsync,
        task_name_id: 4,
        task_name: TASK_NAME.to_owned(),
        priority: 50,
        claims: 1,
        suspect_count: 0,
        sent_alone: perennial_core_store::broker::claims::SentAlone::NotSent,
        placement: perennial_core_store::broker::claims::ClaimedPlacement::SharesProcess,
        due_at: at,
        claimed_at: at,
        begun_at: at,
        lease_until: at,
        deadline: None,
        workflow_run_id: None,
        step_seq: None,
        trace_id: None,
        trace_carrier: None,
        rerun_root_task_run_id: None,
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            42,
        )),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        options_id: 0,
        options_encoded: br#"{"timeout_micros": 5000000, "cancel_grace_micros": 500000}"#.to_vec(),
        stop_requested_before_launch: None,
    }
}

/// An attempt runs alone in a fresh isolated child when the attempt that it
/// replaces was lost in a reused child (seat end 16, stored on the
/// superseded attempt row), or when it is the last try on the `ISOLATED`
/// route of its queue; the last try on a shared route and any other
/// attempt run on any child of their route.
#[test]
fn an_attempt_that_replaces_a_loss_in_a_reused_child_needs_a_fresh_isolated_child() {
    let replaced_by = |seat_end: SeatEndCode| PreparedBegunAttempt {
        replaced_attempt: ReplacedAttempt::Ended { seat_end },
        ..begun_attempt()
    };
    assert!(replaced_by(SeatEndCode::LostInReusedChildProcess).needs_fresh_isolated_child());
    assert!(!replaced_by(SeatEndCode::BodyEnded).needs_fresh_isolated_child());
    assert!(!replaced_by(SeatEndCode::LostWithSharedChildProcess).needs_fresh_isolated_child());
    let first = PreparedBegunAttempt {
        attempt: 1,
        replaced_attempt: ReplacedAttempt::FirstAttempt,
        ..begun_attempt()
    };
    assert!(!first.needs_fresh_isolated_child());
    let last_try_on = |execution_mode: ExecutionMode| PreparedBegunAttempt {
        attempt: 3,
        replaced_attempt: ReplacedAttempt::Ended {
            seat_end: SeatEndCode::BodyEnded,
        },
        execution_mode,
        ..begun_attempt()
    };
    assert!(last_try_on(ExecutionMode::Isolated).needs_fresh_isolated_child());
    assert!(!last_try_on(ExecutionMode::SharedAsync).needs_fresh_isolated_child());
    assert!(!last_try_on(ExecutionMode::SharedThread).needs_fresh_isolated_child());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_start_records_the_client_family_of_its_caller() {
    for (family, expected) in [
        (ClientFamily::Python, "PYTHON"),
        (ClientFamily::Rust, "RUST"),
    ] {
        let database = TestDatabase::create_empty().await;
        let dir = TestDir::new();
        let pid_file = dir.file("child.pid");
        let command = idle_child_recording_pid(Path::new(&pid_file));
        let self_stopped = Arc::new(AtomicBool::new(false));
        let start = WorkerStart {
            family,
            ..start_of(worker_manifest_on(database.url(), &command), &self_stopped)
        };
        let stop = CancellationToken::new();
        let worker = tokio::spawn(run_worker(start, stop.clone()));

        let _class = registered_class(&database).await;
        let recorded: String = database
            .client()
            .query_one("SELECT family FROM perennial.perennial_client_family", &[])
            .await
            .expect("read client family")
            .get(0);
        assert_eq!(recorded, expected);

        stop.cancel();
        let _ended = tokio::time::timeout(STOP_WAIT, worker)
            .await
            .expect("worker stops")
            .expect("join")
            .expect("started");
        database.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_start_uses_the_self_stop_hook_of_its_caller() {
    use crate::worker::runner_beats::SelfStopReason;

    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = idle_child_recording_pid(Path::new(&pid_file));
    let mut document = worker_document_on(database.url(), &command);
    document["recovery"]["beat_interval_micros"] = json!(1_000_000);
    document["recovery"]["self_stop_after_micros"] = json!(2_000_000);
    let reason_slot = Arc::new(std::sync::Mutex::new(None::<SelfStopReason>));
    let reason_clone = Arc::clone(&reason_slot);
    let stop = CancellationToken::new();
    let stop_on_trigger = stop.clone();
    let start = WorkerStart {
        self_stop: Arc::new(FnSelfStopHook(
            move |trigger: crate::worker::runner_beats::SelfStopTrigger| {
                *reason_clone.lock().expect("lock") = Some(trigger.reason);
                stop_on_trigger.cancel();
            },
        )),
        ..start_of(parsed(&document), &Arc::new(AtomicBool::new(false)))
    };
    let worker = tokio::spawn(run_worker(start, stop.clone()));

    let _class = registered_class(&database).await;
    // Declaring the worker dead fires the caller's self_stop hook via StartedBeats.
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now()",
            &[],
        )
        .await
        .expect("declare worker dead");

    until("caller self_stop hook called", BOOT_WAIT, || {
        let slot = Arc::clone(&reason_slot);
        async move { slot.lock().expect("lock").is_some() }
    })
    .await;
    let reason = reason_slot.lock().expect("lock").clone().expect("reason");
    assert!(
        matches!(reason, SelfStopReason::DeclaredDead { .. }),
        "{reason:?}"
    );
    let _ended = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("worker stops")
        .expect("join")
        .expect("started");
    database.drop().await;
}

/// A child that records its pid, then sleeps without sending a ready frame:
/// the worker stays in the child start step of its boot.
fn child_that_never_gets_ready(pid_file: &Path) -> ChildCommand {
    ChildCommand {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!(
                "echo $$ > '{pid}.tmp' && mv '{pid}.tmp' '{pid}'; exec sleep 60",
                pid = pid_file.display()
            )
            .into(),
        ],
    }
}

/// The leaf of the first task fact table of the 14 day class for today's
/// coverage window, on a fresh database where the class has id 1.
async fn first_task_leaf_of_the_registered_class(database: &TestDatabase) -> String {
    let today_text: String = database
        .client()
        .query_one(
            "SELECT to_char((perennial.perennial_now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD')",
            &[],
        )
        .await
        .expect("read the database date")
        .get(0);
    let today = chrono::NaiveDate::parse_from_str(&today_text, "%Y-%m-%d")
        .expect("parse the database date");
    let (lower_date, _) =
        *perennial_core_store::history::periods::aligned_ranges_ahead(today, 1, 2)
            .last()
            .expect("a coverage window");
    perennial_core_store::history::ddl::runtime_names::period_leaf_name(
        perennial_core_store::history::names::TASK_FACT_TABLES[0].table_name,
        1,
        lower_date,
    )
    .expect("a leaf name")
    .as_str()
    .to_owned()
}

/// A session that holds the DDL lock of `relation`.
async fn hold_ddl_lock(url: &str, relation: &str) -> tokio_postgres::Client {
    let holder = perennial_core_store::test_support::connect(url).await;
    let got: bool = holder
        .query_one(
            "SELECT pg_try_advisory_lock($1::integer, hashtext($2::text))",
            &[
                &perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL,
                &relation,
            ],
        )
        .await
        .expect("take the DDL lock")
        .get(0);
    assert!(got, "the DDL lock of {relation} was free");
    holder
}

/// Waits until the booting worker's coverage pass waits on the DDL lock and
/// at least one heartbeat beat committed while it waits.
async fn wait_for_worker_held_at_coverage(database: &TestDatabase) {
    let db = database;
    until(
        "the boot coverage pass waits on the DDL lock",
        BOOT_WAIT,
        || async move {
            db.client()
                .query_one(
                    "SELECT count(*) FROM pg_locks \
                 WHERE locktype = 'advisory' AND NOT granted AND classid = $1::integer::oid",
                    &[&perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL],
                )
                .await
                .map(|row| row.get::<_, i64>(0) >= 1)
                .unwrap_or(false)
        },
    )
    .await;
    until(
        "a heartbeat beat while coverage waits",
        BOOT_WAIT,
        || async move {
            db.client()
                .query_one("SELECT beat_count FROM perennial.perennial_workers", &[])
                .await
                .map(|row| row.get::<_, i64>(0) >= 1)
                .unwrap_or(false)
        },
    )
    .await;
}

/// Waits until `ops.health()` reports the worker's facts.
async fn wait_for_reported_worker(pool: &CorePool) {
    use perennial_core_store::broker::ops::health::{read_health, HealthReadSettings};
    use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;

    let watch = FeedSequencerWatch::new();
    let watch_ref = &watch;
    until(
        "the worker facts in health after the coverage pass",
        BOOT_WAIT,
        || async move {
            read_health(
                pool,
                StatementLog::Off,
                HealthReadSettings {
                    sequencer_watch: watch_ref,
                    ranges_required: 2,
                },
            )
            .await
            .map(|report| report.workers.reported().next().is_some())
            .unwrap_or(false)
        },
    )
    .await;
}

/// Checks the first reported facts of the worker and the passing range check.
fn assert_first_reported_worker(report: &perennial_core_store::broker::ops::health::HealthReport) {
    use perennial_core_store::broker::ops::health::{HealthCheckName, HealthStatus};

    let reported = report
        .workers
        .reported()
        .next()
        .expect("the reported worker");
    assert_eq!(reported.snapshot.profile.as_deref(), Some(PROFILE_NAME));
    assert_eq!(reported.snapshot.queues, vec!["default".to_owned()]);
    assert_eq!(reported.snapshot.seats.total(), 1);
    assert_eq!(report.workers.not_yet_reported().count(), 0);
    let future = report
        .checks
        .iter()
        .find(|check| check.name == HealthCheckName::FutureIdRanges)
        .expect("the future id range check");
    assert_eq!(future.status, HealthStatus::Passing, "{}", future.detail);
}

/// Stops the worker that waits in the child start of its boot and closes its
/// test pool.
async fn stop_booting_worker(
    worker: tokio::task::JoinHandle<Result<WorkerRunEnd, WorkerStartRefused>>,
    stop: CancellationToken,
    pool: CorePool,
) {
    stop.cancel();
    let ended = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("the worker stops within its bound")
        .expect("the worker task ends")
        .expect("the worker started");
    assert!(
        matches!(
            ended,
            WorkerRunEnd::StoppedDuringBoot(ref boot)
                if matches!(boot, StoppedDuringBoot::Children(_))
        ),
        "expected StoppedDuringBoot::Children, got {ended:?}"
    );
    pool.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_reports_its_first_state_only_after_its_coverage_pass() {
    use perennial_core_store::broker::ops::health::{read_health, HealthReadSettings};
    use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;

    let database = perennial_core_store::test_support::installed_database().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_retention_classes \
                 (retention_class_id, family, kind, period_days, leaf_days) \
             VALUES (1, 1, 1, 14, 1)",
            &[],
        )
        .await
        .expect("insert the task retention class");
    let leaf = first_task_leaf_of_the_registered_class(&database).await;
    let holder = hold_ddl_lock(database.url(), &leaf).await;
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = start_of(
        worker_manifest_on(
            database.url(),
            &child_that_never_gets_ready(Path::new(&pid_file)),
        ),
        &self_stopped,
    );
    let stop = CancellationToken::new();
    let worker = tokio::spawn(run_worker(start, stop.clone()));
    let pool = session_core_pool_for_test_url(database.url(), 4);
    wait_for_worker_held_at_coverage(&database).await;
    let watch = FeedSequencerWatch::new();
    let settings = HealthReadSettings {
        sequencer_watch: &watch,
        ranges_required: 2,
    };
    let held = read_health(&pool, StatementLog::Off, settings)
        .await
        .expect("read health while coverage waits");
    assert_eq!(held.workers.not_yet_reported().count(), 1);
    assert_eq!(held.workers.reported().count(), 0);

    let released: bool = holder
        .query_one(
            "SELECT pg_advisory_unlock($1::integer, hashtext($2::text))",
            &[
                &perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL,
                &leaf.as_str(),
            ],
        )
        .await
        .expect("release the DDL lock")
        .get(0);
    assert!(released);
    drop(holder);
    wait_for_reported_worker(&pool).await;
    let report = read_health(&pool, StatementLog::Off, settings)
        .await
        .expect("read health after coverage");
    assert_first_reported_worker(&report);

    stop_booting_worker(worker, stop, pool).await;
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_stopped_while_children_boot_stops_its_spawned_children() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    // Child writes its pid and sleeps without ever sending Ready, so boot waits in child start.
    let command = ChildCommand {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!(
                "echo $$ > '{pid}.tmp' && mv '{pid}.tmp' '{pid}'; exec sleep 60",
                pid = pid_file
            )
            .into(),
        ],
    };
    let self_stopped = Arc::new(AtomicBool::new(false));
    let start = start_of(worker_manifest_on(database.url(), &command), &self_stopped);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(run_worker(start, stop.clone()));

    until("child wrote its pid during boot", BOOT_WAIT, || {
        let path = pid_file.clone();
        async move { Path::new(&path).exists() }
    })
    .await;
    let pid = recorded_pid(Path::new(&pid_file));
    stop.cancel();

    let ended = tokio::time::timeout(STOP_WAIT, worker)
        .await
        .expect("start ends within stop wait")
        .expect("join")
        .expect("stopped during boot is Ok");
    assert!(
        matches!(
            ended,
            WorkerRunEnd::StoppedDuringBoot(ref boot)
                if matches!(boot, StoppedDuringBoot::Children(_))
        ),
        "expected StoppedDuringBoot::Children, got {ended:?}"
    );
    assert!(
        process_ended(pid),
        "child {pid} must be stopped when boot ends stopped"
    );
    database.drop().await;
}

/// Dispatching 100 attempts that share one `options_id` through the worker's
/// options cache parses `task_options` once and shares the retry rule slices.
#[test]
fn dispatching_100_attempts_with_one_options_id_parses_task_options_once() {
    use perennial_core_model::core::task::retry::{
        reset_top_level_parse_count, top_level_parse_count, StoredOptions, StoredOptionsCache,
        StoredRetry,
    };

    let queues = QueueNames::of_registered(&std::collections::HashMap::from([(
        "default".to_owned(),
        3,
    )]));
    let cache = StoredOptionsCache::default();
    let options_json = br#"{"timeout_micros": 5000000, "cancel_grace_micros": 500000, "retry_policy": {"max_retries": 3, "intervals_micros": [1000000], "backoff_strategy": "exponential", "jitter_percent": 10, "retry_for": ["TRANSIENT_FAILURE"]}}"#;
    let attempt = PreparedBegunAttempt {
        options_id: 77,
        options_encoded: options_json.to_vec(),
        ..begun_attempt()
    };

    reset_top_level_parse_count();
    let mut first_retry_for_ptr: Option<*const String> = None;
    for _ in 0..100 {
        let ChildRun::Ready(claimed) =
            child_run_of_cached(&attempt, b"{}".to_vec(), &queues, &cache)
        else {
            panic!("valid UTF-8 input is ready");
        };
        let StoredOptions::Readable {
            retry: StoredRetry::Policy(rule),
            ..
        } = &claimed.task.options
        else {
            panic!("expected readable options with retry policy");
        };
        let ptr = rule.retry_for().as_ptr();
        match first_retry_for_ptr {
            None => first_retry_for_ptr = Some(ptr),
            Some(expected) => assert_eq!(
                ptr, expected,
                "cached retry_for slice must be shared without cloning"
            ),
        }
    }

    assert_eq!(cache.parse_count(), 1, "cache must parse options_id once");
    assert_eq!(
        top_level_parse_count(),
        1,
        "100 dispatches of one options_id must run 1 top-level JSON parse"
    );
}
