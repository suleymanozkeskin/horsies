//! The fit of the profile at boot: the memory record of the selected
//! profile, and the connection record after the connect of a worker process
//! on a database of its own, as the worker builder calls them.

use std::time::Duration;

use super::*;
use crate::worker::connection_fit::{worker_connection_need_for_workload, BootLogLevel};
use perennial_core_db::db::LoopWork;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::config::worker_profile::{
    IsolatedChildren, IsolatedSetting, ParentPool, PoolSizeSetting, WorkerProfile,
    MAX_CHILD_POOL_CONNECTIONS,
};
use perennial_core_model::core::declarations::{TaskOptionsSpec, TaskPlacement};
use perennial_core_store::broker::connect::{connect_process, ConnectingProcess};
use perennial_core_store::test_support::TestDatabase;

/// The start of every record of the profile `default`.
const PROFILE_RECORD: &str = "Worker profile 'default': ";

/// The settings of `config`, parsed for the pools of a worker parent.
fn worker_inputs(
    config: &PostgresConfig,
) -> perennial_core_store::broker::connect_inputs::ConnectInputs {
    perennial_core_store::broker::connect_inputs::ConnectInputs::parse_config(
        config.clone(),
        perennial_core_store::broker::PoolProfile::Worker,
    )
    .expect("the settings parse")
}

fn bounded<const MIN: u32, const MAX: u32>(value: u32) -> BoundedU32<MIN, MAX> {
    BoundedU32::try_from(value).expect("a test value inside its bounds")
}

/// The profile `default` of `children` isolated children (each with a pool
/// of one connection) and a parent pool of `parent_pool` connections.
fn selected(children: u32, parent_pool: u32) -> SelectedProfile {
    SelectedProfile {
        name: "default".to_owned(),
        profile: WorkerProfile {
            isolated: IsolatedSetting::IsolatedChildren(IsolatedChildren::new(bounded(children))),
            pool: ParentPool {
                max_size: PoolSizeSetting::PoolSize {
                    connections: bounded(parent_pool),
                },
            },
            ..WorkerProfile::default()
        },
    }
}

/// The usable slots of the server of `database`, read here and not through
/// the code under test.
async fn usable_slots(database: &TestDatabase) -> u32 {
    let usable: i32 = database
        .client()
        .query_one(
            "SELECT current_setting('max_connections')::int \
                    - current_setting('superuser_reserved_connections')::int \
                    - COALESCE(current_setting('reserved_connections', true), '0')::int",
            &[],
        )
        .await
        .expect("read the usable slots of the test server")
        .get(0);
    u32::try_from(usable).expect("the test server has usable slots")
}

const ONE_CODE_RETRY: [&str; 5] = [
    "TASK_STUCK",
    "TASK_BLOCKED_EVENT_LOOP",
    "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
    "TASK_TIMEOUT",
    "ATTEMPT_LOST_WITH_WORKER",
];

/// A queued task `name` on `queue` whose policy retries `code`.
fn retried_task(name: &str, queue: &str, mode: ExecutionMode, code: &str) -> TaskDeclaration {
    let options = format!(
        r#"{{"retry_policy":{{"max_retries":2,"intervals_micros":[1000000,1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["{code}"]}},"good_until":null,"timeout_micros":1000000,"execution":"SHARED_ASYNC","cancel_grace_micros":1000000}}"#
    );
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue.to_owned(),
            execution_mode: mode,
            run_limit: None,
            retention: None,
        },
        options: TaskOptionsSpec::from_encoded(options.into_bytes()),
        published_value_names: Vec::new(),
    }
}

/// The profile `default` with one shared async child and no isolated one.
fn shared_only() -> SelectedProfile {
    SelectedProfile {
        name: "default".to_owned(),
        profile: WorkerProfile::default(),
    }
}

/// A retry that runs in an isolated child only, in a worker that starts
/// none, is named at boot with its tasks. Another retry is not, and neither
/// is an isolated task or a task of another worker.
#[test]
fn a_worker_with_no_isolated_child_warns_of_the_tasks_whose_retry_needs_one() {
    let served = ServedQueues::of_manifest(&perennial_core_model::worker_manifest::Queues::Default)
        .expect("the default queue is served");
    let shared = ExecutionMode::SharedAsync;
    let tasks: Vec<TaskDeclaration> = ONE_CODE_RETRY
        .iter()
        .map(|code| retried_task(&format!("on.{code}"), "default", shared, code))
        .chain([
            retried_task("isolated", "default", ExecutionMode::Isolated, "TASK_STUCK"),
            retried_task("elsewhere", "other", shared, "TASK_STUCK"),
            retried_task(
                "thread",
                "default",
                ExecutionMode::SharedThread,
                "TASK_STUCK",
            ),
        ])
        .collect();
    let line = log_isolated_retries_at_boot(&shared_only(), &served, &tasks).expect("a warning");
    assert!(line.starts_with(PROFILE_RECORD), "{line}");
    assert!(
        line.contains("this worker starts one on demand, in the place of a shared seat"),
        "{line}"
    );
    assert!(
        line.ends_with(
            "Tasks with such a retry: on.TASK_STUCK, on.TASK_BLOCKED_EVENT_LOOP, \
             on.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS and 1 more"
        ),
        "{line}"
    );
    assert_eq!(
        log_isolated_retries_at_boot(&selected(1, 4), &served, &tasks),
        None,
        "an isolated child runs the retry"
    );
    assert_eq!(
        log_isolated_retries_at_boot(&shared_only(), &served, &tasks[3..6]),
        None,
        "no other task needs an isolated child"
    );
}

/// A profile with no per-child memory limit has no sum to compare: the
/// last record says so at info level, and every record names the profile.
#[test]
fn the_memory_fit_at_boot_ends_with_the_comparison_of_the_selected_profile() {
    let records = log_memory_fit_at_boot(&selected(2, 4));

    let last = records.last().expect("the comparison record");
    assert_eq!(last.level, BootLogLevel::Info);
    assert_eq!(
        last.message,
        format!(
            "{PROFILE_RECORD}no per-child memory limit, so there is no sum to compare with \
             the memory"
        )
    );
    assert!(
        records
            .iter()
            .all(|record| record.message.starts_with(PROFILE_RECORD)),
        "{records:?}"
    );
}

/// After the connect of a worker, the connection fit reads the server limit
/// on the worker's main pool: a profile that fits is logged at info level
/// with the connections of its workload (a worker of tasks only opens no
/// child connection; a worker of workflows opens the pool of each child);
/// a parent pool above the usable slots is a warning, and nothing refuses
/// the worker.
#[tokio::test]
async fn after_a_worker_connect_the_connection_fit_counts_its_workload_and_warns_above_the_server()
{
    let database = TestDatabase::create_empty().await;
    let mut config = PostgresConfig::from_database_url(database.url());
    config.pool_size = 4;
    config.max_overflow = 0;
    let connection = connect_process(
        &worker_inputs(&config),
        ClientFamily::Rust,
        ConnectingProcess::Worker {
            loops: LoopWork::WorkerParent {
                beat_interval: Duration::from_secs(5),
            },
        },
    )
    .await
    .expect("the worker connects");
    let open = connection
        .core()
        .pools()
        .expect("the pools of a connected process are open");
    let usable = usable_slots(&database).await;

    let small = selected(3, 2);
    let mut totals = Vec::new();
    for workload in [
        WorkerWorkloadKind::TasksOnly,
        WorkerWorkloadKind::WithWorkflows,
    ] {
        let record =
            log_connection_fit_at_boot(&small, workload, &config, open.main(), StatementLog::Off)
                .await;
        let total = worker_connection_need_for_workload(&small.profile, &config, workload).total();
        assert_eq!(record.level, BootLogLevel::Info, "{}", record.message);
        assert!(
            record.message.starts_with(&format!(
                "{PROFILE_RECORD}one worker opens up to {total} Postgres connections itself, of \
                 {usable} usable on the server"
            )),
            "{}",
            record.message
        );
        totals.push(total);
    }
    assert_eq!(totals[1] - totals[0], 3, "one pooled connection per child");

    let parent_pool = (usable + 1).min(MAX_CHILD_POOL_CONNECTIONS);
    let oversized = selected(1, parent_pool);
    let record = log_connection_fit_at_boot(
        &oversized,
        WorkerWorkloadKind::TasksOnly,
        &config,
        open.main(),
        StatementLog::Off,
    )
    .await;
    let total = worker_connection_need_for_workload(
        &oversized.profile,
        &config,
        WorkerWorkloadKind::TasksOnly,
    )
    .total();
    assert_eq!(record.level, BootLogLevel::Warning, "{}", record.message);
    assert!(
        record.message.starts_with(&format!(
            "{PROFILE_RECORD}one worker opens up to {total} Postgres connections itself, not \
             counting task code; the server has {usable} usable slots"
        )),
        "{}",
        record.message
    );

    drop(open);
    let _closed = connection.close().await;
    database.drop().await;
}
